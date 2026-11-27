//! Running a plan: operators that pull rows from the store, one at a time.
//!
//! Every operator hands out one row per call, so a query holds only what its
//! operators need to remember: a scan holds one batch of the store, a filter
//! nothing, and only a sort or a distinct holds rows, within the memory
//! budget of the query. A sort under a limit keeps no more than the rows
//! that the limit lets through.
//!
//! A scan through an index fetches the row behind every entry and keeps the
//! row only when the entry is exactly the one that the row has now. A row
//! that changes while the scan runs can leave a stale entry behind for a
//! moment, or two entries for one row; neither is ever reported, and no row
//! is reported twice.

use std::collections::{HashMap, HashSet, VecDeque};

/// A hasher for the small byte keys of a grouping.
///
/// The group index hashes the encoded key of every row, which on a scan of
/// millions of rows is the inner loop of the aggregate. The default hasher is
/// collision-resistant but slow on short keys; xxh3 is fast and is already a
/// dependency of the engine.
#[derive(Default, Clone, Copy)]
pub(crate) struct GroupHasher(u64);

impl std::hash::Hasher for GroupHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        self.0 = xxhash_rust::xxh3::xxh3_64(bytes);
    }
}

/// A map from an encoded group key to its slot, hashed with [`GroupHasher`].
pub(crate) type GroupIndex = HashMap<Vec<u8>, usize, std::hash::BuildHasherDefault<GroupHasher>>;
use std::fs::{File, OpenOptions};
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use serde::{Deserialize, Serialize};

use crate::store::Store;
use spyd_core::error::QueryError;
use spyd_core::types::datum::{DataType, Value};
use spyd_core::{SpydError, SpydResult};

use crate::catalog::RuleAction;
use crate::catalog::{
    CollectionSchema, IndexSchema, index_prefix, prefix_end, row_prefix_for_format,
};
use crate::collation::Collation;
use crate::columnar;
use crate::encryption::Keyring;
use crate::expr::{Context, Expr};
use crate::fulltext;
use crate::keys::{Direction, decode_value, encode_text_prefix, encode_value};
use crate::partition::{PARTITION_BUCKETS, list_partition_of, partition_of, range_partition_of};
use crate::plan::{
    Access, Aggregate, AggregateFunction, AggregateKind, GroupingSets, JoinKind, KeyRange,
    MAX_GROUPING_SETS, Plan, Scan, SetOperator, SortKey, merge_join_is_ordered,
};
use crate::row::{ROW_FORMAT, decode_row_with_keys, encode_field, encryption_aad, write_varint};
use crate::simd;
use crate::types::{
    Number, coerce, group_key_with, is_integer_type, is_numeric_type, sort_order_with,
};

/// A row: one value per column.
pub type Row = Vec<Value>;

/// Rows that a scan reads from the store per batch.
const SCAN_BATCH: usize = 256;

/// The number of columnar segment keys read in one storage call.
///
/// A columnar scan reads segments, not rows, and one segment may hold tens of
/// thousands of rows. Asking the store for a handful of keys at a time turns
/// a scan of a large collection into a sequence of tiny tree walks, so this
/// is much larger than [`SCAN_BATCH`].
const SEGMENT_BATCH: usize = 256;

/// How many partitions a grace hash join writes when its build side outgrows
/// the query memory budget. Equal keys always land in the same partition.
const GRACE_JOIN_PARTITIONS: usize = 32;

/// The most rows that one recursive common table expression may produce.
///
/// A recursive definition holds its rows, so its size is memory as well as
/// time. The bound is high enough for a hierarchy of many levels and low
/// enough that a definition which never ends is stopped with an error instead
/// of exhausting the process. The store budget of the statement is checked as
/// well, so a configured limit can stop the definition earlier.
pub const MAX_RECURSIVE_ROWS: usize = 100_000;

/// The most rounds that one recursive common table expression may run.
///
/// A round produces the rows of the next round, so a definition that adds at
/// least one row runs forever without a condition that ends it. The bound
/// turns that mistake into an error that names the definition.
pub const MAX_RECURSIVE_ITERATIONS: usize = 1_000;

/// A sorted run that was moved out of memory.
struct SpillArea {
    directory: PathBuf,
    next: u64,
}

static SPILL_SEQUENCE: AtomicU64 = AtomicU64::new(0);

impl SpillArea {
    fn new() -> SpydResult<SpillArea> {
        let sequence = SPILL_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_nanos())
            .unwrap_or(0);
        let directory = std::env::temp_dir().join(format!(
            "spyddb-spill-{}-{stamp}-{sequence}",
            std::process::id()
        ));
        spyd_storage::security::create_private_directory(&directory)?;
        Ok(SpillArea { directory, next: 0 })
    }

    fn writer(&mut self) -> SpydResult<(PathBuf, BufWriter<File>)> {
        self.next = self.next.saturating_add(1);
        let path = self.directory.join(format!("run-{}", self.next));
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .map_err(|error| {
                SpydError::Io(std::io::Error::new(
                    error.kind(),
                    format!("the sort spill file cannot be created: {error}"),
                ))
            })?;
        Ok((path, BufWriter::new(file)))
    }
}

impl Drop for SpillArea {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

#[derive(Serialize, Deserialize)]
struct RunRecord {
    keys: Vec<Value>,
    row: Row,
}

struct Run {
    reader: BufReader<File>,
    current: Option<RunRecord>,
}

/// Write one row for a partitioned join.
fn write_spill_row(writer: &mut BufWriter<File>, row: &Row) -> SpydResult<()> {
    let body = serde_json::to_vec(row).map_err(|error| {
        SpydError::Internal(format!("a join spill row cannot be encoded: {error}"))
    })?;
    writer
        .write_all(&(body.len() as u32).to_le_bytes())
        .and_then(|()| writer.write_all(&body))
        .map_err(SpydError::Io)
}

/// A partition file as an operator.
struct SpillRowOperator {
    reader: BufReader<File>,
    done: bool,
}

impl SpillRowOperator {
    fn open(path: &Path) -> SpydResult<SpillRowOperator> {
        let file = File::open(path).map_err(|error| {
            SpydError::Io(std::io::Error::new(
                error.kind(),
                format!("the join spill partition cannot be opened: {error}"),
            ))
        })?;
        Ok(SpillRowOperator {
            reader: BufReader::new(file),
            done: false,
        })
    }
}

impl Operator for SpillRowOperator {
    fn next(&mut self) -> SpydResult<Option<Row>> {
        if self.done {
            return Ok(None);
        }
        let mut length = [0u8; 4];
        match self.reader.read_exact(&mut length) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => {
                self.done = true;
                return Ok(None);
            }
            Err(error) => return Err(SpydError::Io(error)),
        }
        let length = u32::from_le_bytes(length) as usize;
        if length > 64 * 1024 * 1024 {
            return Err(SpydError::Corruption(
                "a join spill record is larger than the spill bound".to_owned(),
            ));
        }
        let mut body = vec![0u8; length];
        self.reader.read_exact(&mut body).map_err(SpydError::Io)?;
        let row = serde_json::from_slice(&body).map_err(|error| {
            SpydError::Corruption(format!("a join spill record is damaged: {error}"))
        })?;
        Ok(Some(row))
    }
}

impl Run {
    fn open(path: &Path) -> SpydResult<Run> {
        let file = File::open(path).map_err(|error| {
            SpydError::Io(std::io::Error::new(
                error.kind(),
                format!("the sort spill run cannot be opened: {error}"),
            ))
        })?;
        let mut run = Run {
            reader: BufReader::new(file),
            current: None,
        };
        run.advance()?;
        Ok(run)
    }

    fn advance(&mut self) -> SpydResult<()> {
        let mut length = [0u8; 4];
        match self.reader.read_exact(&mut length) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => {
                self.current = None;
                return Ok(());
            }
            Err(error) => return Err(SpydError::Io(error)),
        }
        let length = u32::from_le_bytes(length) as usize;
        if length > 64 * 1024 * 1024 {
            return Err(SpydError::Corruption(
                "a sort spill record is larger than the spill bound".to_owned(),
            ));
        }
        let mut body = vec![0u8; length];
        self.reader.read_exact(&mut body).map_err(SpydError::Io)?;
        let record = serde_json::from_slice(&body).map_err(|error| {
            SpydError::Corruption(format!("a sort spill record is damaged: {error}"))
        })?;
        self.current = Some(record);
        Ok(())
    }
}

/// The per-operator measurements of one `EXPLAIN ANALYZE` run.
#[derive(Default)]
pub struct Profile {
    entries: parking_lot::Mutex<Vec<Arc<ProfileEntry>>>,
}

struct ProfileEntry {
    label: String,
    rows: AtomicU64,
    nanos: AtomicU64,
}

impl Profile {
    fn entry(&self, label: String) -> Arc<ProfileEntry> {
        let entry = Arc::new(ProfileEntry {
            label,
            rows: AtomicU64::new(0),
            nanos: AtomicU64::new(0),
        });
        self.entries.lock().push(Arc::clone(&entry));
        entry
    }

    pub fn lines(&self) -> Vec<String> {
        self.entries
            .lock()
            .iter()
            .map(|entry| {
                format!(
                    "profile: {} rows={} time={:.3} ms",
                    entry.label,
                    entry.rows.load(Ordering::Relaxed),
                    entry.nanos.load(Ordering::Relaxed) as f64 / 1_000_000.0
                )
            })
            .collect()
    }
}

struct ProfileOperator<'a> {
    input: Box<dyn Operator + 'a>,
    entry: Arc<ProfileEntry>,
}

impl Operator for ProfileOperator<'_> {
    fn next(&mut self) -> SpydResult<Option<Row>> {
        let started = std::time::Instant::now();
        let result = self.input.next();
        self.entry.nanos.fetch_add(
            started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
            Ordering::Relaxed,
        );
        if matches!(result, Ok(Some(_))) {
            self.entry.rows.fetch_add(1, Ordering::Relaxed);
        }
        result
    }

    fn next_batch(&mut self, limit: usize) -> SpydResult<Option<Vec<Row>>> {
        let started = std::time::Instant::now();
        let result = self.input.next_batch(limit);
        self.entry.nanos.fetch_add(
            started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
            Ordering::Relaxed,
        );
        if let Ok(Some(rows)) = &result {
            self.entry
                .rows
                .fetch_add(rows.len() as u64, Ordering::Relaxed);
        }
        result
    }
}

fn plan_label(plan: &Plan) -> String {
    match plan {
        Plan::Scan(scan) => format!("scan {}", scan.collection.name),
        Plan::Values { .. } => "values".to_owned(),
        Plan::External { table, .. } => format!("external {}", table.display()),
        Plan::TableFunction { name, .. } => format!("table_function {name}"),
        Plan::LockRows { .. } => "lock rows".to_owned(),
        Plan::Filter { .. } => "filter".to_owned(),
        Plan::Project { .. } => "project".to_owned(),
        Plan::Sort { .. } => "sort".to_owned(),
        Plan::Limit { .. } => "limit".to_owned(),
        Plan::Distinct { .. } => "distinct".to_owned(),
        Plan::Count { .. } => "count".to_owned(),
        Plan::Aggregate { .. } => "aggregate".to_owned(),
        Plan::Window { .. } => "window".to_owned(),
        Plan::Unnest { .. } => "unnest".to_owned(),
        Plan::Walk { graph_index, .. } => {
            if graph_index.is_some() {
                "walk (graph index)".to_owned()
            } else {
                "walk".to_owned()
            }
        }
        Plan::GraphAlgo {
            algo, graph_index, ..
        } => {
            let indexed = graph_index.is_some()
                && matches!(
                    algo,
                    crate::plan::BoundGraphAlgo::ShortestPath { .. }
                        | crate::plan::BoundGraphAlgo::Degree { .. }
                );
            if indexed {
                format!("{} (graph index)", algo.label())
            } else {
                algo.label().to_owned()
            }
        }
        Plan::Join { .. } => "join".to_owned(),
        Plan::SetOperation { .. } => "set operation".to_owned(),
        Plan::WorkingTable { .. } => "working table".to_owned(),
        Plan::Recursive { name, .. } => format!("recursive {name}"),
    }
}

/// What a running query needs: the store, the values of its parameters and
/// its clock, and the memory it may hold.
pub struct Runtime<'a> {
    pub engine: &'a dyn Store,
    pub context: Context<'a>,
    pub budget: &'a Budget,
    pub keyring: Option<Arc<Keyring>>,
    /// The tenant namespace of the session, when multi-tenancy is enabled.
    pub tenant: Option<u64>,
    /// Per-tenant storage limits, zero meaning unlimited.
    pub tenant_max_bytes: u64,
    pub tenant_max_rows: u64,
    pub columnar_zone_maps: bool,
    pub columnar_vectorized: bool,
    /// Whether the statement writes the rule-policy decisions that its scans
    /// make to the audit log. When it is off, the scans do not evaluate an
    /// audit rule at all: there is nobody to read the count.
    pub policy_audit: bool,
    /// The nodes of an `EXPLAIN ANALYZE` run, when profiling is enabled.
    pub profile: Option<Arc<Profile>>,
    /// The most threads that one scan of the statement may use. One means
    /// every scan is sequential.
    pub parallelism: usize,
    /// The connectors a deployment installed, so a scan of a declared kind is
    /// answered by one. `None` means none, which is what a runtime built
    /// without a database — a test of an operator, a plan — has.
    pub connectors: Option<&'a spyd_connect::Connectors>,
    /// The transports a location is read through. `None` means the local one,
    /// which is what a runtime built without a database has.
    pub transports: Option<&'a std::sync::Arc<spyd_connect::transport::TransportChain>>,
    /// The S3 store a lake table reads its snapshot from, when a deployment
    /// configured one. `None` means a lake table must name a local directory.
    pub s3: Option<&'a spyd_connect::s3::S3Config>,
    /// An object store installed directly, for an archive or an ILM stage.
    ///
    /// This is the seam a test uses: an archive is read through the same
    /// interface whether the bytes are in a bucket or in memory.
    pub object_store: Option<&'a std::sync::Arc<dyn spyd_connect::ObjectStore>>,
    /// Hop and visited-node bounds for graph traversals and shortest paths.
    pub graph_limits: crate::ml::GraphLimits,
}

/// The sentinel of a budget with no deadline.
const UNSET_DEADLINE: u64 = u64::MAX;

/// The monotonic origin that every deadline is measured from.
///
/// A deadline is stored as nanoseconds since this origin rather than as a
/// wall-clock instant. Reading a monotonic clock is far cheaper than reading
/// the system time, and `check_deadline` runs on every row of every operator,
/// so the difference matters. An origin is fixed once per process, so a
/// deadline set by one thread and checked by another means the same thing.
fn deadline_origin() -> std::time::Instant {
    static ORIGIN: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    *ORIGIN.get_or_init(std::time::Instant::now)
}

fn monotonic_nanos() -> u64 {
    u64::try_from(deadline_origin().elapsed().as_nanos()).unwrap_or(UNSET_DEADLINE - 1)
}

fn deadline_to_nanos(deadline: std::time::Instant) -> u64 {
    let remaining = deadline
        .checked_duration_since(std::time::Instant::now())
        .unwrap_or_default();
    monotonic_nanos().saturating_add(u64::try_from(remaining.as_nanos()).unwrap_or(u64::MAX))
}

/// The memory that a query may hold in rows that it remembers.
#[derive(Debug)]
pub struct Budget {
    limit: usize,
    /// Shared atomically so that the workers of a parallel scan charge one
    /// budget at the same time. The accounting unit is a byte count, so a
    /// relaxed update is enough: the exact total matters, the ordering does
    /// not.
    used: AtomicUsize,
    deadline: AtomicU64,
    cancellation: Option<crate::CancellationToken>,
}

impl<'a> Runtime<'a> {
    /// A runtime for a plan that runs inside an enclosing row, with the
    /// subquery engine that evaluates it.
    pub fn with_outer<'b>(
        &'b self,
        outer: &'b [&'b [Value]],
        subqueries: &'b dyn crate::expr::Subqueries,
    ) -> Runtime<'b> {
        Runtime {
            engine: self.engine,
            context: crate::expr::Context {
                parameters: self.context.parameters,
                now: self.context.now,
                token_key: self.context.token_key,
                tenant: self.context.tenant,
                outer,
                subqueries: Some(subqueries),
            },
            budget: self.budget,
            keyring: self.keyring.clone(),
            tenant: self.tenant,
            tenant_max_bytes: self.tenant_max_bytes,
            tenant_max_rows: self.tenant_max_rows,
            columnar_zone_maps: self.columnar_zone_maps,
            columnar_vectorized: self.columnar_vectorized,
            policy_audit: self.policy_audit,
            profile: self.profile.clone(),
            parallelism: self.parallelism,
            connectors: self.connectors,
            transports: self.transports,
            s3: self.s3,
            object_store: self.object_store,
            graph_limits: self.graph_limits,
        }
    }

    /// A runtime for a plan whose parameters are `parameters`, with no
    /// enclosing row. A procedure body runs this way under the caller's
    /// budget and tenant namespace.
    pub fn with_parameters<'b>(&'b self, parameters: &'b [Value]) -> Runtime<'b> {
        Runtime {
            engine: self.engine,
            context: crate::expr::Context {
                parameters,
                now: self.context.now,
                token_key: self.context.token_key,
                tenant: self.context.tenant,
                outer: &[],
                subqueries: None,
            },
            budget: self.budget,
            keyring: self.keyring.clone(),
            tenant: self.tenant,
            tenant_max_bytes: self.tenant_max_bytes,
            tenant_max_rows: self.tenant_max_rows,
            columnar_zone_maps: self.columnar_zone_maps,
            columnar_vectorized: self.columnar_vectorized,
            policy_audit: self.policy_audit,
            profile: self.profile.clone(),
            parallelism: self.parallelism,
            connectors: self.connectors,
            transports: self.transports,
            s3: self.s3,
            object_store: self.object_store,
            graph_limits: self.graph_limits,
        }
    }
}

impl Budget {
    pub fn new(limit: usize) -> Budget {
        Budget {
            limit,
            used: AtomicUsize::new(0),
            deadline: AtomicU64::new(UNSET_DEADLINE),
            cancellation: None,
        }
    }

    /// Stop the statement at `deadline`, if one is set.
    pub fn set_deadline(&self, deadline: Option<std::time::Instant>) {
        self.deadline.store(
            deadline.map(deadline_to_nanos).unwrap_or(UNSET_DEADLINE),
            Ordering::Release,
        );
    }

    /// Attach the token that asks this statement to stop.
    pub fn set_cancellation(&mut self, cancellation: Option<crate::CancellationToken>) {
        self.cancellation = cancellation;
    }

    /// Refuse the statement if its deadline has passed or it was cancelled.
    pub fn check_deadline(&self) -> SpydResult<()> {
        if let Some(cancellation) = &self.cancellation {
            cancellation.check()?;
        }
        let deadline = self.deadline.load(Ordering::Acquire);
        if deadline != UNSET_DEADLINE && monotonic_nanos() >= deadline {
            return Err(QueryError::Cancelled.into());
        }
        Ok(())
    }

    /// Refuse the statement if its deadline has passed, checking at most once
    /// per `stride` calls.
    ///
    /// The per-row check is an atomic load and a monotonic clock read, which
    /// is the right cost for a row-at-a-time operator. A columnar loop reads
    /// tens of thousands of rows in one segment and can afford to check every
    /// few hundred: a statement that must stop still stops, and the loop no
    /// longer pays a clock read per row.
    pub fn check_deadline_every(&self, index: usize) -> SpydResult<()> {
        if index.is_multiple_of(256) {
            return self.check_deadline();
        }
        // A cancellation is the one signal that must not wait for the stride,
        // so it is read every row; it is a single relaxed atomic load on a
        // flag that almost never changes.
        if let Some(cancellation) = &self.cancellation {
            cancellation.check()?;
        }
        Ok(())
    }

    /// Account for `bytes` more, refusing to pass the limit.
    pub fn take(&self, bytes: usize) -> SpydResult<()> {
        self.check_deadline()?;
        let previous = self.used.fetch_add(bytes, Ordering::AcqRel);
        let used = previous.saturating_add(bytes);
        if used > self.limit {
            // Put the reservation back before failing, so a caller that
            // catches the error sees the budget it started with.
            self.used.fetch_sub(bytes, Ordering::AcqRel);
            return Err(QueryError::ResourceBudgetExceeded(format!(
                "the query needs more than the {} of memory that it may hold; narrow it with \
                 `where`, or sort fewer rows with `take`",
                memory_text(self.limit)
            ))
            .into());
        }
        Ok(())
    }

    pub fn give_back(&self, bytes: usize) {
        self.used
            .fetch_sub(bytes.min(self.used()), Ordering::AcqRel);
    }

    pub fn used(&self) -> usize {
        self.used.load(Ordering::Acquire)
    }

    pub fn limit(&self) -> usize {
        self.limit
    }

    pub(crate) fn cancellation(&self) -> Option<&crate::CancellationToken> {
        self.cancellation.as_ref()
    }
}

/// A memory limit as it is written in an error, in the largest unit that
/// states it exactly: a limit of a few kilobytes is not "0 MiB".
fn memory_text(limit: usize) -> String {
    const KIB: usize = 1024;
    const MIB: usize = 1024 * 1024;
    if limit >= MIB {
        format!("{} MiB", limit / MIB)
    } else if limit >= KIB {
        format!("{} KiB", limit / KIB)
    } else {
        format!("{limit} bytes")
    }
}

/// The approximate memory of a row.
pub fn row_size(row: &[Value]) -> usize {
    row.iter()
        .map(|value| {
            std::mem::size_of::<Value>()
                + match value {
                    Value::String(text) | Value::Text(text) => text.len(),
                    Value::Bytes(bytes) => bytes.len(),
                    Value::Vector(items) => items.len() * 4,
                    Value::Json(document) => document.to_string().len(),
                    _ => 0,
                }
        })
        .sum::<usize>()
        + std::mem::size_of::<Row>()
}

/// An operator that produces rows. Operators that can produce rows in blocks
/// override `next_batch`; the default keeps point operators row-at-a-time.
pub trait Operator {
    fn next(&mut self) -> SpydResult<Option<Row>>;

    fn next_batch(&mut self, limit: usize) -> SpydResult<Option<Vec<Row>>> {
        let limit = limit.max(1);
        let mut rows = Vec::new();
        while rows.len() < limit {
            match self.next()? {
                Some(row) => rows.push(row),
                None => break,
            }
        }
        Ok((!rows.is_empty()).then_some(rows))
    }
}

/// Open `plan` as a tree of operators.
pub fn open<'a>(plan: &'a Plan, runtime: &'a Runtime<'a>) -> SpydResult<Box<dyn Operator + 'a>> {
    let input = open_unprofiled(plan, runtime)?;
    if let Some(profile) = runtime.profile.as_ref() {
        Ok(Box::new(ProfileOperator {
            input,
            entry: profile.entry(plan_label(plan)),
        }))
    } else {
        Ok(input)
    }
}

/// Open one scan sequentially, with its downsample operator when it has one.
fn open_scan<'a>(scan: &'a Scan, runtime: &'a Runtime<'a>) -> SpydResult<Box<dyn Operator + 'a>> {
    let mut input: Option<Box<dyn Operator + 'a>> =
        Some(Box::new(ScanOperator::open(scan, runtime)?));
    if let Some(operator) = DownsampleOperator::try_open(scan, &mut input, runtime)? {
        Ok(Box::new(operator))
    } else {
        Ok(input.expect("the scan was not taken"))
    }
}

fn open_unprofiled<'a>(
    plan: &'a Plan,
    runtime: &'a Runtime<'a>,
) -> SpydResult<Box<dyn Operator + 'a>> {
    Ok(match plan {
        Plan::Scan(scan) => {
            match open_parallel_scan(scan, runtime, runtime.parallelism)? {
                Some(operator) => operator,
                // An index scan is a contiguous range of one index, so it is
                // splittable the same way a full scan is.
                None => match ParallelIndexScan::open(scan, runtime, runtime.parallelism)? {
                    Some(operator) => Box::new(operator),
                    None => open_scan(scan, runtime)?,
                },
            }
        }
        Plan::Values { rows, .. } => Box::new(ValuesOperator { rows: rows.iter() }),
        Plan::External { table, .. } => Box::new(ExternalOperator::open(table, runtime)?),
        Plan::TableFunction {
            arguments, body, ..
        } => Box::new(TableFunctionOperator::open(arguments, body, runtime)?),
        Plan::LockRows { input, targets } => Box::new(LockRowsOperator {
            input: open(input, runtime)?,
            targets: targets
                .iter()
                .map(|target| {
                    (
                        RowCodec::new(target.collection.clone()).with_tenant(runtime.tenant),
                        target.key_fields.clone(),
                        target.mode,
                        target.policy,
                    )
                })
                .collect(),
            runtime,
        }),
        Plan::Filter { input, condition } => Box::new(FilterOperator {
            input: open(input, runtime)?,
            condition,
            runtime,
            program: crate::compile::compile(condition),
        }),
        Plan::Project {
            input, expressions, ..
        } => Box::new(ProjectOperator {
            input: open(input, runtime)?,
            expressions,
            runtime,
        }),
        Plan::Sort { input, keys, limit } => {
            let limit = match limit {
                Some(limit) => Some(count_of(limit, runtime, "take")?),
                None => None,
            };
            let source: Box<dyn Operator + 'a> = if let Plan::Scan(scan) = input.as_ref() {
                match columnar_rows(scan, runtime)? {
                    Some(rows) => Box::new(OwnedRowsOperator::new(rows)),
                    None => open(input, runtime)?,
                }
            } else {
                open(input, runtime)?
            };
            Box::new(SortOperator {
                input: Some(source),
                keys,
                limit,
                runtime,
                sorted: VecDeque::new(),
                runs: Vec::new(),
                spill: None,
                initialized: false,
                emitted: 0,
                held: 0,
            })
        }
        Plan::Limit { input, skip, take } => {
            let skip = match skip {
                Some(skip) => count_of(skip, runtime, "skip")?,
                None => 0,
            };
            let take = match take {
                Some(take) => Some(count_of(take, runtime, "take")?),
                None => None,
            };
            Box::new(LimitOperator {
                input: open(input, runtime)?,
                skip,
                take,
            })
        }
        Plan::Walk {
            input,
            edges,
            from,
            to,
            weight,
            direction,
            start,
            hops,
            graph_index,
            columns,
        } => Box::new(WalkOperator {
            input: open(input, runtime)?,
            edges: open(edges, runtime)?,
            from: *from,
            to: *to,
            weight: *weight,
            direction: *direction,
            start: start.as_ref(),
            hops,
            graph_index: graph_index.clone(),
            node_type: columns[0].ty.data_type(),
            runtime,
            initialized: false,
            pending: VecDeque::new(),
        }),
        Plan::GraphAlgo {
            input,
            edges,
            from,
            to,
            algo,
            graph_index,
            columns,
        } => Box::new(GraphAlgoOperator {
            input: open(input, runtime)?,
            edges: open(edges, runtime)?,
            from: *from,
            to: *to,
            algo,
            graph_index: graph_index.clone(),
            node_type: columns[0].ty.data_type(),
            runtime,
            initialized: false,
            pending: VecDeque::new(),
        }),
        Plan::Unnest {
            input, expression, ..
        } => Box::new(UnnestOperator {
            input: open(input, runtime)?,
            expression,
            runtime,
            pending: VecDeque::new(),
        }),
        Plan::Distinct { input } => {
            if let Some(operator) = ColumnarDistinctOperator::try_open(input, runtime)? {
                Box::new(operator)
            } else {
                Box::new(DistinctOperator {
                    input: open(input, runtime)?,
                    collations: input
                        .columns()
                        .iter()
                        .map(|column| column.collation)
                        .collect(),
                    seen: HashSet::new(),
                    runtime,
                    held: 0,
                })
            }
        }
        Plan::Count { input, .. } => {
            if let Some(operator) = ColumnarCountOperator::try_open(input, runtime)? {
                Box::new(operator)
            } else {
                Box::new(CountOperator {
                    input: Some(open(input, runtime)?),
                })
            }
        }
        Plan::Aggregate {
            input,
            group,
            sets,
            aggregates,
            ..
        } => {
            if let Some(operator) =
                ColumnarAggregateOperator::try_open(input, group, sets, aggregates, runtime)?
            {
                Box::new(operator)
            } else {
                Box::new(AggregateOperator {
                    input: Some(open(input, runtime)?),
                    group,
                    collations: group.iter().map(Expr::collation).collect(),
                    sets,
                    aggregates,
                    runtime,
                    output: VecDeque::new(),
                    held: 0,
                    spill: None,
                    runs: Vec::new(),
                    partials: Vec::new(),
                    folded_rows: 0,
                })
            }
        }
        Plan::Join {
            left,
            right,
            kind,
            condition,
            equal,
            ..
        } => {
            if let Some(operator) = ColumnarJoinOperator::try_open(
                left,
                right,
                *kind,
                condition.as_ref(),
                equal,
                runtime,
            )? {
                return Ok(Box::new(operator));
            }
            let merge = !equal.is_empty()
                && merge_join_is_ordered(left, equal, true)
                && merge_join_is_ordered(right, equal, false);
            if merge {
                Box::new(MergeJoinOperator {
                    left: Some(open(left, runtime)?),
                    right: Some(open(right, runtime)?),
                    left_width: left.columns().len(),
                    right_width: right.columns().len(),
                    kind: *kind,
                    condition: condition.as_ref(),
                    equal,
                    runtime,
                    output: VecDeque::new(),
                    held: 0,
                })
            } else {
                Box::new(JoinOperator {
                    left: Some(open(left, runtime)?),
                    right: Some(open(right, runtime)?),
                    left_width: left.columns().len(),
                    right_width: right.columns().len(),
                    kind: *kind,
                    condition: condition.as_ref(),
                    equal,
                    runtime,
                    built: Vec::new(),
                    table: HashMap::new(),
                    matched: Vec::new(),
                    pending: VecDeque::new(),
                    unmatched: None,
                    held: 0,
                    grace: None,
                    spill_allowed: true,
                })
            }
        }
        Plan::Window {
            input, functions, ..
        } => {
            let source: Box<dyn Operator + 'a> = if let Plan::Scan(scan) = input.as_ref() {
                match columnar_rows(scan, runtime)? {
                    Some(rows) => Box::new(OwnedRowsOperator::new(rows)),
                    None => open(input, runtime)?,
                }
            } else {
                open(input, runtime)?
            };
            crate::window::open(source, functions, runtime)
        }
        Plan::SetOperation {
            left,
            right,
            operator,
        } => Box::new(SetOperationOperator {
            left: open(left, runtime)?,
            right: Some(open(right, runtime)?),
            operator: *operator,
            collations: left
                .columns()
                .iter()
                .map(|column| column.collation)
                .collect(),
            runtime,
            seen: HashSet::new(),
            other: HashMap::new(),
            on_right: false,
            held: 0,
        }),
        Plan::Recursive {
            name,
            working,
            base,
            step,
            distinct,
            ..
        } => Box::new(RecursiveOperator {
            runtime,
            name,
            working: *working,
            base,
            step,
            distinct: *distinct,
            collations: base
                .columns()
                .iter()
                .map(|column| column.collation)
                .collect(),
            rows: VecDeque::new(),
            seen: HashSet::new(),
            done: false,
            held: 0,
        }),
        Plan::WorkingTable { .. } => {
            return Err(SpydError::Internal(
                "a recursive work table reached the executor without being bound".to_owned(),
            ));
        }
    })
}

/// Run `plan` to the end, collecting its rows.
fn collect_operator(
    mut operator: Box<dyn Operator + '_>,
    runtime: &Runtime<'_>,
    max_rows: usize,
) -> SpydResult<Vec<Row>> {
    let mut rows = Vec::new();
    while let Some(batch) = operator.next_batch(SCAN_BATCH)? {
        for row in batch {
            runtime.budget.check_deadline()?;
            if rows.len() == max_rows {
                return Err(QueryError::ResourceBudgetExceeded(format!(
                    "the query returns more than {max_rows} rows; page through it with `take` and `skip`, \
                     or narrow it with `where`"
                ))
                .into());
            }
            runtime.budget.take(row_size(&row))?;
            rows.push(row);
        }
    }
    Ok(rows)
}

pub fn collect(plan: &Plan, runtime: &Runtime<'_>, max_rows: usize) -> SpydResult<Vec<Row>> {
    let operator = open(plan, runtime)?;
    collect_operator(operator, runtime, max_rows)
}

/// Execute `scan` over an explicit list of primary-key byte slices, preserving row-decoding,
/// column projection, and filter checks.
pub(crate) fn collect_scan_by_primary_keys(
    scan: &Scan,
    runtime: &Runtime<'_>,
    primary_keys: Vec<Vec<u8>>,
    max_rows: usize,
) -> SpydResult<Vec<Row>> {
    if primary_keys.is_empty() {
        return Ok(Vec::new());
    }
    let operator = ScanOperator::open_primary_keys(scan, runtime, primary_keys)?;
    collect_operator(Box::new(operator), runtime, max_rows)
}

fn count_of(expr: &Expr, runtime: &Runtime<'_>, what: &str) -> SpydResult<usize> {
    let value = expr.eval(&[], &runtime.context)?;
    match Number::of(&value) {
        Some(Number::Integer(count)) if count >= 0 => Ok(count.min(usize::MAX as i128) as usize),
        _ => Err(QueryError::TypeError(format!(
            "`{what}` needs a whole number of rows that is not negative"
        ))
        .into()),
    }
}

// ------------------------------------------------------------------ codec

/// How the rows of a collection are written in the store.
pub struct RowCodec {
    pub collection: Arc<CollectionSchema>,
    /// The live fields, in the order of the columns of a scan.
    pub fields: Vec<(u16, DataType)>,
    position_of: HashMap<u16, usize>,
    /// The positions of the fields of the primary key, in key order.
    pub key: Vec<usize>,
    /// The position of the field that names the partition of a row, when the
    /// collection is written in the partitioned format.
    partition: Option<usize>,
    /// Whether the rows are stored under a partition prefix.
    partitioned: bool,
    /// The upper bounds of a range-partitioned collection.
    partition_bounds: Vec<Value>,
    /// The listed values of a list-partitioned collection.
    partition_values: Vec<Value>,
    /// For every position, the value that a row written before the field was
    /// added holds there.
    missing: Vec<Value>,
    /// Whether each position is stored in an encrypted envelope.
    encrypted: Vec<bool>,
    row_oriented: Vec<bool>,
    keyring: Option<Arc<Keyring>>,
    /// The tenant whose row and index namespace this codec addresses.
    tenant: Option<u64>,
}

impl RowCodec {
    pub fn new(collection: Arc<CollectionSchema>) -> RowCodec {
        let fields: Vec<(u16, DataType)> = collection
            .live_fields()
            .map(|field| (field.id, field.data_type.clone()))
            .collect();
        let position_of: HashMap<u16, usize> = fields
            .iter()
            .enumerate()
            .map(|(position, (id, _))| (*id, position))
            .collect();
        let key = collection
            .primary_key
            .iter()
            .map(|id| position_of[id])
            .collect();
        let partitioned = collection.partition_format != crate::catalog::PARTITION_FORMAT_LEGACY;
        let partition = if partitioned {
            collection.partition_by.map(|id| position_of[&id])
        } else {
            None
        };
        let partition_bounds = collection.partition_bounds.clone();
        let partition_values = collection.partition_values.clone();
        let missing = collection
            .live_fields()
            .map(|field| field.missing.clone().unwrap_or(Value::Null))
            .collect();
        let encrypted = collection
            .live_fields()
            .map(|field| field.encrypted)
            .collect();
        let row_oriented = collection
            .live_fields()
            .map(|field| field.layout == crate::catalog::Layout::Row)
            .collect();
        RowCodec {
            collection,
            fields,
            position_of,
            key,
            partition,
            partitioned,
            partition_bounds,
            partition_values,
            missing,
            encrypted,
            row_oriented,
            keyring: None,
            tenant: None,
        }
    }

    /// Attach the keyring used for encrypted fields.
    pub fn with_keyring(mut self, keyring: Option<Arc<Keyring>>) -> RowCodec {
        self.keyring = keyring;
        self
    }

    /// Address the row and index namespace of `tenant`.
    pub fn with_tenant(mut self, tenant: Option<u64>) -> RowCodec {
        self.tenant = tenant;
        self
    }

    pub fn tenant(&self) -> Option<u64> {
        self.tenant
    }

    /// The prefix of every row or index entry of `index` in the namespace
    /// of this codec's tenant.
    pub fn index_prefix_of(&self, index: u16) -> Vec<u8> {
        match self.tenant {
            Some(tenant) => crate::catalog::tenant_index_prefix(tenant, self.collection.id, index),
            None => index_prefix(self.collection.id, index),
        }
    }

    pub fn position(&self, id: u16) -> usize {
        self.position_of[&id]
    }

    /// Whether new rows use immutable columnar or mixed PAX segments.
    pub fn is_columnar(&self) -> bool {
        self.collection.uses_segment_store()
    }

    /// The layout that a segment of this collection is encoded with.
    pub(crate) fn columnar_layout(&self) -> columnar::Layout<'_> {
        columnar::Layout {
            collection: self.collection.id,
            fields: &self.fields,
            encrypted: &self.encrypted,
            row_oriented: &self.row_oriented,
            missing: &self.missing,
            tenant: self.tenant,
            keyring: self.keyring.as_deref(),
        }
    }

    /// Decode a stored row, following a columnar pointer when the value is
    /// one. The pointer and the segment are separate versioned values, so a
    /// historical snapshot can see the pointer and segment that belong to it.
    pub fn decode_stored(
        &self,
        store: &dyn Store,
        key: &[u8],
        value: &[u8],
        needed: Option<&[bool]>,
    ) -> SpydResult<Row> {
        let Some(pointer) = columnar::decode_pointer(value) else {
            return self.decode_selected(key, value, needed);
        };
        let segment = store
            .get(&columnar::segment_key(
                self.tenant,
                self.collection.id,
                pointer.segment,
            ))?
            .ok_or_else(|| {
                SpydError::Corruption(
                    "a columnar pointer names a segment that does not exist".to_owned(),
                )
            })?;
        // An index probe knows which columns its condition reads, so only
        // those are decompressed; the rest of the segment's columns are
        // skipped by their length.
        let mut row = columnar::decode_row_selected(
            &self.columnar_layout(),
            &segment,
            pointer.ordinal,
            needed,
        )?;
        if self.row_key(&row)? != key {
            return Err(SpydError::Corruption(
                "a columnar pointer names a row with a different primary key".to_owned(),
            ));
        }
        if let Some(needed) = needed {
            for (position, needed) in needed.iter().enumerate() {
                if !needed && !self.key.contains(&position) {
                    row[position] = Value::Null;
                }
            }
        }
        Ok(row)
    }

    /// The prefix of every row key of the collection, whichever partition it
    /// belongs to.
    ///
    /// A partitioned collection stores a row under a marker that no index
    /// identifier uses and then its partition, so this prefix covers every
    /// partition of the collection.
    pub fn row_prefix_all(&self) -> Vec<u8> {
        row_prefix_for_format(
            self.tenant,
            self.collection.id,
            self.collection.partition_format,
        )
    }

    /// The prefix of every row key of the collection.
    ///
    /// This is the prefix that a full scan reads: every partition of a
    /// partitioned collection, and the one index of a collection that was
    /// written before the partition slice.
    pub fn row_prefix(&self) -> Vec<u8> {
        self.row_prefix_all()
    }

    /// The prefix of the row keys of `partition`.
    ///
    /// A collection that is not partitioned has one partition, and this is
    /// the prefix of every row key of it.
    pub fn row_prefix_for(&self, partition: u32) -> Vec<u8> {
        let mut key = self.row_prefix_all();
        if self.partitioned {
            key.extend_from_slice(&partition.to_be_bytes());
        }
        key
    }

    /// Whether the rows of the collection are stored under a partition
    /// prefix.
    pub fn is_partitioned(&self) -> bool {
        self.partitioned
    }

    /// The position of the field that names the partition of a row.
    fn partition_position(&self) -> SpydResult<usize> {
        self.partition.ok_or_else(|| {
            SpydError::Internal(
                "a collection without a partition field has no partition".to_owned(),
            )
        })
    }

    /// The partition that a value of the partition field belongs to.
    pub fn partition_of_value(&self, value: &Value) -> SpydResult<u32> {
        if !self.partition_bounds.is_empty() {
            return Ok(range_partition_of(value, &self.partition_bounds));
        }
        if !self.partition_values.is_empty() {
            return Ok(list_partition_of(value, &self.partition_values));
        }
        let position = self.partition_position()?;
        let mut bytes = Vec::new();
        encode_value(
            &mut bytes,
            value,
            &self.fields[position].1,
            Direction::Ascending,
        )?;
        Ok(partition_of(&bytes, PARTITION_BUCKETS))
    }

    /// The partition that `row` belongs to.
    pub fn partition_of_row(&self, row: &[Value]) -> SpydResult<u32> {
        let position = self.partition_position()?;
        self.partition_of_value(&row[position])
    }

    /// The partition that the encoded primary key of a row belongs to.
    ///
    /// The partition field is part of the primary key, so an index entry, a
    /// full-text posting, or any other structure that names a row by the
    /// bytes of its key still names its partition: the field is read back
    /// from the key itself rather than from the row.
    pub fn partition_of_primary(&self, primary: &[u8]) -> SpydResult<u32> {
        let partition = self.partition_position()?;
        let mut rest = primary;
        for &position in &self.key {
            let start = primary.len() - rest.len();
            decode_value(&mut rest, &self.fields[position].1, Direction::Ascending)?;
            if position == partition {
                let end = primary.len() - rest.len();
                if !self.partition_bounds.is_empty() {
                    let mut encoded = &primary[start..end];
                    let value =
                        decode_value(&mut encoded, &self.fields[position].1, Direction::Ascending)?;
                    return Ok(range_partition_of(&value, &self.partition_bounds));
                }
                if !self.partition_values.is_empty() {
                    let mut encoded = &primary[start..end];
                    let value =
                        decode_value(&mut encoded, &self.fields[position].1, Direction::Ascending)?;
                    return Ok(list_partition_of(&value, &self.partition_values));
                }
                return Ok(partition_of(&primary[start..end], PARTITION_BUCKETS));
            }
        }
        Err(SpydError::Internal(
            "the partition field is not part of the primary key".to_owned(),
        ))
    }

    /// Append the encoding of the primary key of `row` to `out`.
    pub fn encode_primary(&self, out: &mut Vec<u8>, row: &[Value]) -> SpydResult<()> {
        for &position in &self.key {
            encode_value(
                out,
                &row[position],
                &self.fields[position].1,
                Direction::Ascending,
            )?;
        }
        Ok(())
    }

    /// The key under which `row` is stored when primary-key values sit at
    /// arbitrary column offsets (for example in a joined row).
    pub fn row_key_at(&self, row: &[Value], key_fields: &[usize]) -> SpydResult<Vec<u8>> {
        let mut primary = Vec::new();
        for (&row_pos, &codec_pos) in key_fields.iter().zip(&self.key) {
            let value = row.get(row_pos).ok_or_else(|| {
                SpydError::Internal("row lock key field position out of bounds".to_owned())
            })?;
            let (_, data_type) = &self.fields[codec_pos];
            encode_value(&mut primary, value, data_type, Direction::Ascending)?;
        }
        self.row_key_from_primary(&primary)
    }

    /// The key under which `row` is stored.
    ///
    /// A row of a partitioned collection is stored under its partition, so a
    /// change of the partition field of a row moves it to another key.
    pub fn row_key(&self, row: &[Value]) -> SpydResult<Vec<u8>> {
        let mut primary = Vec::new();
        self.encode_primary(&mut primary, row)?;
        if self.partitioned {
            let partition = self.partition_of_row(row)?;
            let mut key = self.row_prefix_for(partition);
            key.extend_from_slice(&primary);
            return Ok(key);
        }
        let mut key = self.row_prefix_all();
        key.extend_from_slice(&primary);
        Ok(key)
    }

    /// The value that stores the fields of `row` outside its primary key.
    pub fn row_value(&self, row: &[Value]) -> SpydResult<Vec<u8>> {
        // A null is written out only where leaving it out would read as the
        // value of rows older than the field.
        let mut fields: Vec<(u16, &DataType, &Value, bool, usize)> = self
            .fields
            .iter()
            .enumerate()
            .filter(|(position, _)| !self.key.contains(position))
            .map(|(position, (id, data_type))| {
                (
                    *id,
                    data_type,
                    &row[position],
                    !matches!(self.missing[position], Value::Null),
                    position,
                )
            })
            .collect();
        fields.sort_unstable_by_key(|(id, _, _, _, _)| *id);
        let mut out = vec![ROW_FORMAT];
        for (id, data_type, value, keep_null, position) in fields {
            if matches!(value, Value::Null) {
                if keep_null {
                    write_varint(&mut out, (u64::from(id) << 1) | 1);
                }
                continue;
            }
            if self.encrypted[position] {
                let keyring = self.keyring.as_ref().ok_or_else(|| {
                    SpydError::InvalidArgument(
                        "an encrypted field cannot be written without a keyring".to_owned(),
                    )
                })?;
                let mut plaintext = Vec::new();
                encode_field(&mut plaintext, value, data_type)?;
                let ciphertext = keyring.encrypt(
                    &plaintext,
                    &encryption_aad(self.tenant, self.collection.id, id),
                )?;
                write_varint(&mut out, (u64::from(id) << 1) | (1 << 63));
                write_varint(&mut out, ciphertext.len() as u64);
                out.extend_from_slice(&ciphertext);
            } else {
                write_varint(&mut out, u64::from(id) << 1);
                encode_field(&mut out, value, data_type)?;
            }
        }
        Ok(out)
    }

    /// The row key that holds `primary`, the encoded primary key of a row.
    ///
    /// A partitioned collection names the partition of the row with the bytes
    /// of its primary key, so a structure that holds only those bytes, as an
    /// index entry does, still names the row without a second lookup.
    pub fn row_key_from_primary(&self, primary: &[u8]) -> SpydResult<Vec<u8>> {
        if !self.partitioned {
            let mut key = self.row_prefix_all();
            key.extend_from_slice(primary);
            return Ok(key);
        }
        let partition = self.partition_of_primary(primary)?;
        let mut key = self.row_prefix_for(partition);
        key.extend_from_slice(primary);
        Ok(key)
    }

    /// The entry that `index` holds for `row`.
    ///
    /// A full-text index holds one entry for each word of the row rather
    /// than one key for the row; its entries are the ones that
    /// [`crate::fulltext::entries_for_row`] builds.
    pub fn index_key(&self, index: &IndexSchema, row: &[Value]) -> SpydResult<Vec<u8>> {
        if index.kind.is_fulltext() {
            return Err(SpydError::Internal(format!(
                "the full-text index `{}` has no single entry for a row",
                index.name
            )));
        }
        let mut key = self.index_prefix_of(index.id);
        for (slot, id) in index.fields.iter().enumerate() {
            let position = self.position(*id);
            if index.kind == crate::catalog::IndexKind::Blind {
                self.append_blind_token(&mut key, *id, &row[position])?;
            } else {
                encode_value(
                    &mut key,
                    &row[position],
                    &self.fields[position].1,
                    // A field the index stores in reverse is encoded
                    // inverted, so a forward scan of the index delivers the
                    // descending order without a sort.
                    index.direction(slot),
                )?;
            }
        }
        self.encode_primary(&mut key, row)?;
        Ok(key)
    }

    fn append_blind_token(&self, out: &mut Vec<u8>, id: u16, value: &Value) -> SpydResult<()> {
        let keyring = self.keyring.as_ref().ok_or_else(|| {
            SpydError::InvalidArgument(
                "a blind index cannot be written without a keyring".to_owned(),
            )
        })?;
        let position = self.position(id);
        let mut plaintext = Vec::new();
        encode_value(
            &mut plaintext,
            value,
            &self.fields[position].1,
            Direction::Ascending,
        )?;
        out.extend_from_slice(
            &keyring.blind(&plaintext, &crate::row::blind_aad(self.collection.id, id)),
        );
        Ok(())
    }

    /// The prefix of the entries of `index` for the values that `row` has
    /// in the fields of the index.
    pub fn index_values_prefix(&self, index: &IndexSchema, row: &[Value]) -> SpydResult<Vec<u8>> {
        if index.kind.is_fulltext() {
            return Err(SpydError::Internal(format!(
                "the full-text index `{}` has no single entry for a row",
                index.name
            )));
        }
        let mut key = self.index_prefix_of(index.id);
        for (slot, id) in index.fields.iter().enumerate() {
            let position = self.position(*id);
            if index.kind == crate::catalog::IndexKind::Blind {
                self.append_blind_token(&mut key, *id, &row[position])?;
            } else {
                encode_value(
                    &mut key,
                    &row[position],
                    &self.fields[position].1,
                    index.direction(slot),
                )?;
            }
        }
        Ok(key)
    }

    /// The row stored under `key` with `value`.
    pub fn decode(&self, key: &[u8], value: &[u8]) -> SpydResult<Row> {
        self.decode_selected(key, value, None)
    }

    /// The row stored under `key`, reading only the live columns that
    /// `needed` selects.
    ///
    /// The key always holds every primary-key field, and those fields are
    /// small; the value is where a document, a text, or a vector lives, and a
    /// scan that does not read one of them does not have to pay for it.
    pub fn decode_selected(
        &self,
        key: &[u8],
        value: &[u8],
        needed: Option<&[bool]>,
    ) -> SpydResult<Row> {
        let mut row = self.missing.clone();
        let mut rest = key
            .get(self.row_prefix_all().len()..)
            .ok_or_else(|| SpydError::Corruption("a row key is truncated".to_owned()))?;
        let partition = if self.partitioned {
            let bytes = rest
                .get(..4)
                .ok_or_else(|| SpydError::Corruption("a row key is truncated".to_owned()))?;
            rest = &rest[4..];
            Some(u32::from_be_bytes(
                bytes.try_into().expect("four bytes of a partition"),
            ))
        } else {
            None
        };
        let primary = rest;
        for &position in &self.key {
            row[position] =
                decode_value(&mut rest, &self.fields[position].1, Direction::Ascending)?;
        }
        if !rest.is_empty() {
            return Err(SpydError::Corruption(
                "a row key holds more than its primary key".to_owned(),
            ));
        }
        if let Some(partition) = partition
            && self.partition_of_primary(primary)? != partition
        {
            return Err(SpydError::Corruption(
                "a row key names a partition that its primary key does not".to_owned(),
            ));
        }
        let needed_field = |id: u16| -> bool {
            match needed {
                None => true,
                Some(needed) => self
                    .position_of
                    .get(&id)
                    .and_then(|position| needed.get(*position))
                    .copied()
                    .unwrap_or(false),
            }
        };
        for (id, field_value) in decode_row_with_keys(
            value,
            self.collection.as_ref(),
            needed_field,
            self.keyring.as_deref(),
            self.collection.id,
            self.tenant,
        )? {
            // A field that was dropped still has bytes in an old row.
            if let Some(&position) = self.position_of.get(&id) {
                row[position] = field_value;
            }
        }
        Ok(row)
    }

    /// The row key that an entry of `index` points to.
    pub fn row_key_of_entry(&self, index: &IndexSchema, entry: &[u8]) -> SpydResult<Vec<u8>> {
        let mut rest = entry
            .get(self.index_prefix_of(index.id).len()..)
            .ok_or_else(|| SpydError::Corruption("an index entry is truncated".to_owned()))?;
        for (slot, id) in index.fields.iter().enumerate() {
            if index.kind == crate::catalog::IndexKind::Blind {
                if rest.len() < 32 {
                    return Err(SpydError::Corruption(
                        "a blind index entry is truncated".to_owned(),
                    ));
                }
                rest = &rest[32..];
            } else {
                let position = self.position(*id);
                decode_value(&mut rest, &self.fields[position].1, index.direction(slot))?;
            }
        }
        // The entry ends with the encoded primary key, which names the
        // partition of the row in the partitioned format.
        self.row_key_from_primary(rest)
    }
}

// ----------------------------------------------------------------- ranges

/// A bound of a range, converted to the type of its field.
enum Bound {
    Value(Value),
    /// The bound cannot narrow the range, which then reads further.
    Open,
    /// No value of the field can satisfy the bound.
    Empty,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Side {
    Low,
    High,
    Equal,
}

/// The value of the type of a field that bounds the field's values no more
/// tightly than `value` does from `side`. The scan checks every row against
/// its condition, so a bound may always read more than it has to, never less.
fn bound_of(value: &Value, data_type: &DataType, side: Side) -> Bound {
    if let Value::Null = value {
        return Bound::Empty;
    }
    if let Ok(exact) = coerce(value, data_type) {
        // A float that a narrower float rounds may land on either side.
        if matches!(data_type, DataType::F32 | DataType::F64) {
            let exact_float = match (Number::of(value), &exact) {
                (Some(Number::Float(original)), Value::F64(stored)) => original == *stored,
                (Some(Number::Float(original)), Value::F32(stored)) => {
                    original == f64::from(*stored)
                }
                (Some(Number::Integer(original)), Value::F64(stored)) => {
                    *stored as i128 == original && stored.abs() < 9.0e15
                }
                (Some(Number::Integer(original)), Value::F32(stored)) => {
                    *stored as i128 == original && stored.abs() < 1.6e7
                }
                _ => false,
            };
            if !exact_float {
                return match (side, exact) {
                    (Side::Equal, _) => Bound::Open,
                    (Side::Low, Value::F64(float)) => Bound::Value(Value::F64(float.next_down())),
                    (Side::High, Value::F64(float)) => Bound::Value(Value::F64(float.next_up())),
                    (Side::Low, Value::F32(float)) => Bound::Value(Value::F32(float.next_down())),
                    (Side::High, Value::F32(float)) => Bound::Value(Value::F32(float.next_up())),
                    _ => Bound::Open,
                };
            }
        }
        return Bound::Value(exact);
    }
    let Some(number) = Number::of(value) else {
        return match (value, data_type) {
            // A timestamp bounds a date by the day that holds it.
            (Value::Timestamp(micros), DataType::Date) => {
                let day = micros.div_euclid(86_400_000_000);
                let day = if side == Side::High && micros.rem_euclid(86_400_000_000) != 0 {
                    day + 1
                } else {
                    day
                };
                match (side, i32::try_from(day)) {
                    (Side::Equal, _) => Bound::Open,
                    (_, Ok(day)) => Bound::Value(Value::Date(day)),
                    _ => Bound::Open,
                }
            }
            _ => Bound::Open,
        };
    };
    let (scale, low, high) = match data_type {
        DataType::Decimal { precision, scale } => {
            let limit = 10i128.pow(u32::from(*precision));
            (*scale, -(limit - 1), limit - 1)
        }
        _ if is_integer_type(data_type) => {
            let (low, high) = integer_range(data_type);
            (0, low, high)
        }
        _ => return Bound::Open,
    };
    if side == Side::Equal {
        // The value converts to no value of the field: a fraction that an
        // integer cannot hold, or a value out of the field's range, equals
        // none; only a float that a decimal cannot hold exactly might.
        return if matches!(number, Number::Float(_))
            && matches!(data_type, DataType::Decimal { .. })
        {
            Bound::Open
        } else {
            Bound::Empty
        };
    }
    let rounded = match scaled_bound(number, scale, side) {
        Ok(rounded) => rounded,
        Err(std::cmp::Ordering::Greater) => i128::MAX,
        Err(_) => i128::MIN,
    };
    let in_range = match side {
        Side::Low if rounded < low => return Bound::Open,
        Side::Low if rounded > high => return Bound::Empty,
        Side::High if rounded > high => return Bound::Open,
        Side::High if rounded < low => return Bound::Empty,
        _ => rounded,
    };
    match data_type {
        DataType::Decimal { scale, .. } => Bound::Value(Value::Decimal {
            mantissa: in_range,
            scale: *scale,
        }),
        _ => coerce(
            &Value::Decimal {
                mantissa: in_range,
                scale: 0,
            },
            data_type,
        )
        .map_or(Bound::Open, Bound::Value),
    }
}

/// `number × 10^scale`, rounded down for a low bound and up for a high one:
/// exact for an integer or a decimal, and for a float scaled by a power of
/// ten, whose product may round either way, one unit wider. `Err` gives the sign of a result too large
/// to hold.
fn scaled_bound(number: Number, scale: u8, side: Side) -> Result<i128, std::cmp::Ordering> {
    let sign = |negative: bool| {
        if negative {
            std::cmp::Ordering::Less
        } else {
            std::cmp::Ordering::Greater
        }
    };
    match number {
        Number::Integer(integer) => 10i128
            .checked_pow(u32::from(scale))
            .and_then(|factor| integer.checked_mul(factor))
            .ok_or(sign(integer < 0)),
        Number::Decimal {
            mantissa,
            scale: from,
        } => {
            if scale >= from {
                10i128
                    .checked_pow(u32::from(scale - from))
                    .and_then(|factor| mantissa.checked_mul(factor))
                    .ok_or(sign(mantissa < 0))
            } else {
                let factor = 10i128.pow(u32::from(from - scale));
                let floor = mantissa.div_euclid(factor);
                let exact = mantissa.rem_euclid(factor) == 0;
                Ok(match side {
                    Side::High if !exact => floor + 1,
                    _ => floor,
                })
            }
        }
        Number::Float(float) => {
            if float.is_nan() {
                return Err(sign(false));
            }
            // The floor and the ceiling of a float are exact; only the
            // product with a power of ten may round.
            let scaled = float * 10f64.powi(i32::from(scale));
            let slack = if scale == 0 { 0.0 } else { 1.0 };
            let widened = match side {
                Side::High => scaled.ceil() + slack,
                _ => scaled.floor() - slack,
            };
            if widened >= 1.7e38 {
                Err(sign(false))
            } else if widened <= -1.7e38 {
                Err(sign(true))
            } else {
                Ok(widened as i128)
            }
        }
    }
}

fn integer_range(data_type: &DataType) -> (i128, i128) {
    match data_type {
        DataType::U8 => (0, i128::from(u8::MAX)),
        DataType::U16 => (0, i128::from(u16::MAX)),
        DataType::U32 => (0, i128::from(u32::MAX)),
        DataType::U64 => (0, i128::from(u64::MAX)),
        DataType::I8 => (i128::from(i8::MIN), i128::from(i8::MAX)),
        DataType::I16 => (i128::from(i16::MIN), i128::from(i16::MAX)),
        DataType::I32 => (i128::from(i32::MIN), i128::from(i32::MAX)),
        _ => (i128::from(i64::MIN), i128::from(i64::MAX)),
    }
}

/// The keys `[start, end)` of a scan; no end means the end of the store.
type KeySpan = (Vec<u8>, Option<Vec<u8>>);

/// The prefix of one partition and the number of leading key fields that it
/// already holds, when the equalities of `range` fix the partition field.
///
/// The partition is derived from the encoded value of the partition field,
/// exactly as [`RowCodec::row_key`] derives it when the row is written. A
/// range that does not fix every key field up to and including the partition
/// field names no partition, and its scan reads them all rather than guess.
fn partition_bounds(
    codec: &RowCodec,
    fields: &[(u16, DataType)],
    range: &KeyRange,
    runtime: &Runtime<'_>,
) -> SpydResult<Option<(Vec<u8>, usize)>> {
    let Some(partition) = codec.partition else {
        return Ok(None);
    };
    let Some(at) = codec.key.iter().position(|position| *position == partition) else {
        return Ok(None);
    };
    if range.equal.len() <= at {
        return Ok(None);
    }
    let mut encoded = Vec::new();
    let mut routed = None;
    for (index, (_, data_type)) in fields.iter().enumerate().take(at + 1) {
        let value = range.equal[index].eval(&[], &runtime.context)?;
        let Bound::Value(value) = bound_of(&value, data_type, Side::Equal) else {
            return Ok(None);
        };
        encode_value(&mut encoded, &value, data_type, Direction::Ascending)?;
        if index == at {
            routed = Some(codec.partition_of_value(&value)?);
        }
    }
    let Some(routed) = routed else {
        return Ok(None);
    };
    let mut prefix = codec.row_prefix_for(routed);
    prefix.extend_from_slice(&encoded);
    Ok(Some((prefix, at + 1)))
}

/// The keys `[start, end)` that a range of the key over `fields` reads,
/// under `prefix`, or `None` when it reads nothing.
pub(crate) fn exact_key_value(value: &Value, ty: &DataType) -> Option<Value> {
    match bound_of(value, ty, Side::Equal) {
        Bound::Value(value) => Some(value),
        Bound::Empty | Bound::Open => None,
    }
}

#[allow(clippy::too_many_arguments)]
fn key_bounds(
    prefix: Vec<u8>,
    fields: &[(u16, DataType)],
    range: &KeyRange,
    runtime: &Runtime<'_>,
    blind: bool,
    collection_id: u32,
    directions: &[Direction],
) -> SpydResult<Option<KeySpan>> {
    // An index that stores a field in reverse encodes every value of it
    // inverted, so its equal values, its bounds, and its text prefix must be
    // inverted the same way or the range would name an empty span.
    let direction = |slot: usize| directions.get(slot).copied().unwrap_or_default();
    let mut fixed = prefix.clone();
    if blind {
        if range.equal.len() != fields.len()
            || range.prefix.is_some()
            || range.low.is_some()
            || range.high.is_some()
        {
            return Ok(None);
        }
        let keyring = runtime.keyring.as_ref().ok_or_else(|| {
            spyd_core::SpydError::InvalidArgument(
                "a blind index cannot be read without a keyring".to_owned(),
            )
        })?;
        for (expr, (id, data_type)) in range.equal.iter().zip(fields) {
            let value = expr.eval(&[], &runtime.context)?;
            let mut plaintext = Vec::new();
            encode_value(&mut plaintext, &value, data_type, Direction::Ascending)?;
            fixed.extend_from_slice(
                &keyring.blind(&plaintext, &crate::row::blind_aad(collection_id, *id)),
            );
        }
        let end = prefix_end(&fixed);
        return Ok(Some((fixed, end)));
    }
    let mut used = 0;
    for (expr, (_, data_type)) in range.equal.iter().zip(fields) {
        match bound_of(&expr.eval(&[], &runtime.context)?, data_type, Side::Equal) {
            Bound::Value(value) => {
                encode_value(&mut fixed, &value, data_type, direction(used))?;
                used += 1;
            }
            Bound::Empty => return Ok(None),
            Bound::Open => break,
        }
    }
    // A text prefix narrows the next field before any range of it, and it is
    // the only bound that a `like` can contribute. The scan still checks the
    // pattern on every row, so the range may be wider than the matches.
    if used == range.equal.len()
        && let Some(prefix) = &range.prefix
        && matches!(
            fields.get(used).map(|(_, data_type)| data_type),
            Some(DataType::String { .. } | DataType::Text)
        )
    {
        let mut start = fixed.clone();
        encode_text_prefix(&mut start, prefix);
        let end = prefix_end(&start);
        if end.as_ref().is_some_and(|end| *end <= start) {
            return Ok(None);
        }
        return Ok(Some((start, end)));
    }

    let mut start = fixed.clone();
    let mut end = prefix_end(&fixed);
    // A range of the next field only narrows when every equal field did.
    if used == range.equal.len()
        && let Some((_, data_type)) = fields.get(used)
    {
        // A range is given in the order of the values, but the key is stored
        // in the index's own order. For an ascending field the two agree. For
        // a descending field the stored bytes are inverted, so the value's
        // lower end is the key's upper end: the bounds trade places.
        let descending = matches!(direction(used), Direction::Descending);
        // The encoded key of the value's lower end, if the range has one.
        let low = match &range.low {
            Some((expr, inclusive)) => {
                match bound_of(&expr.eval(&[], &runtime.context)?, data_type, Side::Low) {
                    Bound::Value(value) => Some((value, *inclusive)),
                    Bound::Empty => return Ok(None),
                    Bound::Open => None,
                }
            }
            None => None,
        };
        let high = match &range.high {
            Some((expr, inclusive)) => {
                match bound_of(&expr.eval(&[], &runtime.context)?, data_type, Side::High) {
                    Bound::Value(value) => Some((value, *inclusive)),
                    Bound::Empty => return Ok(None),
                    Bound::Open => None,
                }
            }
            None => None,
        };
        if let Some((value, inclusive)) = low {
            let mut bound = fixed.clone();
            encode_value(&mut bound, &value, data_type, direction(used))?;
            if descending {
                // `value >= low` keeps encoded keys at or below `bound`.
                end = if inclusive {
                    prefix_end(&bound)
                } else {
                    Some(bound)
                };
            } else {
                // `value >= low` keeps encoded keys at or above `bound`.
                let bound = if inclusive {
                    bound
                } else {
                    prefix_end(&bound).unwrap_or(bound)
                };
                start = bound;
            }
        }
        if let Some((value, inclusive)) = high {
            let mut bound = fixed.clone();
            encode_value(&mut bound, &value, data_type, direction(used))?;
            if descending {
                // `value <= high` keeps encoded keys at or above `bound`.
                let bound = if inclusive {
                    bound
                } else {
                    prefix_end(&bound).unwrap_or(bound)
                };
                start = bound;
            } else {
                // `value <= high` keeps encoded keys at or below `bound`.
                end = if inclusive {
                    prefix_end(&bound)
                } else {
                    Some(bound)
                };
            }
        }
        if start < fixed {
            start = fixed.clone();
        }
    }
    if end.as_ref().is_some_and(|end| *end <= start) {
        return Ok(None);
    }
    Ok(Some((start, end)))
}

// ------------------------------------------------------------------ scans

/// The live `(segment, ordinal)` positions of a columnar collection, packed as
/// one bitmap per segment. A full aggregate scans the pointer entries once
/// instead of doing one random lookup for every physical row.
type PointerMap = HashMap<u64, Vec<u64>>;

/// Whether a columnar collection may be read without the visibility map.
///
/// A columnar collection is append-only in practice: an update rewrites the
/// row's entry, and a delete removes the row key, so a segment ordinal is live
/// exactly while a row key still points at it. That check costs a walk of
/// every row key — 50 ms on 200 000 rows — and it is only necessary when an
/// ordinal can have been superseded. The write counters record every update
/// and delete of the collection, so a collection whose counter shows none can
/// be read straight from its segments, which is the difference between a
/// grouped aggregate at 37 ms and at 94 ms.
///
/// The counters are written in the same atomic batch as the rows they count,
/// so they cannot be behind the data they describe. When they are absent, the
/// collection was written before they existed, and the scan falls back to the
/// visibility map.
fn columnar_is_append_only(codec: &RowCodec, store: &dyn crate::store::Store) -> SpydResult<bool> {
    let counters = crate::write::WriteCounters::read(store, codec.tenant(), codec.collection.id)?;
    Ok(counters.mutations == 0)
}

fn pointer_map(codec: &RowCodec, store: &dyn crate::store::Store) -> SpydResult<PointerMap> {
    let prefix = codec.row_prefix();
    let end = prefix_end(&prefix);
    let mut next = Some(prefix);
    let mut map: PointerMap = HashMap::new();
    while let Some(start) = next {
        let batch = store.scan_batch(&start, end.as_deref(), 2_048)?;
        next = batch.resume;
        for (_, value) in batch.entries {
            let Some(pointer) = columnar::decode_pointer(&value) else {
                continue;
            };
            let word = pointer.ordinal as usize / 64;
            let bit = 1u64 << (pointer.ordinal % 64);
            let bitmap = map.entry(pointer.segment).or_default();
            if bitmap.len() <= word {
                bitmap.resize(word + 1, 0);
            }
            bitmap[word] |= bit;
        }
    }
    Ok(map)
}

fn pointer_live(map: &PointerMap, segment: u64, ordinal: u32) -> bool {
    map.get(&segment).is_some_and(|bitmap| {
        bitmap
            .get(ordinal as usize / 64)
            .is_some_and(|word| word & (1u64 << (ordinal % 64)) != 0)
    })
}

/// Every live row of a full columnar scan, decoded from its segments.
///
/// `None` means that the scan has a shape that the columnar join cannot take:
/// a row store, a filter, a mask, an index, or an unneeded field. The caller
/// then opens the ordinary row join.
fn columnar_full_rows(scan: &Scan, runtime: &Runtime<'_>) -> SpydResult<Option<Vec<Row>>> {
    // A join reads every row of a side and decides each pair, so it must not be
    // narrowed by an access path that skips a row: a probe would answer only the
    // rows its key names. A projected or filtered *full* scan is still every
    // row, so it takes the columnar path — the filter is applied per row, which
    // is exactly what the row operator beside it does.
    //
    // Row-level security, masks and audit rules stay on the row operator, which
    // is the authority for them, and a rolled-up collection keeps the row path
    // because its rows are not the rows that were stored.
    if !matches!(scan.access, Access::Full)
        || scan.security_filter.is_some()
        || !scan.masks.is_empty()
        || !scan.audit_rules.is_empty()
        || !scan.collection.downsample.is_empty()
        || scan.hint_index.is_some()
        || scan.materialized.is_some()
    {
        return Ok(None);
    }
    if scan.filter.is_some() || scan.needed.iter().any(|needed| !needed) {
        return columnar_rows(scan, runtime);
    }
    if !scan.collection.can_scan_segments() {
        return Ok(None);
    }
    let codec = RowCodec::new(Arc::clone(&scan.collection))
        .with_keyring(runtime.keyring.clone())
        .with_tenant(runtime.tenant);
    let layout = codec.columnar_layout();
    if layout.fields.len() != scan.columns.len() {
        return Ok(None);
    }
    let visible = pointer_map(&codec, runtime.engine)?;
    let prefix = columnar::collection_prefix(codec.tenant(), scan.collection.id);
    let end = prefix_end(&prefix);
    let mut next = Some(prefix);
    let mut rows = Vec::new();
    while let Some(start) = next {
        let batch = runtime.engine.scan_keys_batch(&start, end.as_deref(), 16)?;
        next = batch.resume;
        for key in batch.keys {
            runtime.budget.check_deadline()?;
            let segment = columnar::segment_number(&key)?;
            let Some(value) = runtime.engine.get(&key)? else {
                continue;
            };
            let decoded = columnar::decode_batch(&layout, &value)?;
            if decoded.columns.len() != scan.columns.len() {
                return Ok(None);
            }
            for ordinal in 0..decoded.row_count {
                if !pointer_live(&visible, segment, ordinal as u32) {
                    continue;
                }
                rows.push(
                    decoded
                        .columns
                        .iter()
                        .map(|column| column[ordinal].clone())
                        .collect(),
                );
            }
        }
    }
    Ok(Some(rows))
}

/// The live rows of a full columnar scan for the sort and window paths.
///
/// Unlike the join helper, this path may read a projection and applies the
/// scan's pushed-down filter. It refuses anything that needs row-level
/// security, masks, or audit decisions, where the row operator remains the
/// authority.
fn columnar_rows(scan: &Scan, runtime: &Runtime<'_>) -> SpydResult<Option<Vec<Row>>> {
    if !scan.collection.can_scan_segments()
        || !matches!(scan.access, Access::Full)
        || scan.security_filter.is_some()
        || !scan.masks.is_empty()
        || !scan.audit_rules.is_empty()
        || !scan.collection.downsample.is_empty()
        || scan.hint_index.is_some()
        || scan.materialized.is_some()
    {
        return Ok(None);
    }
    let codec = RowCodec::new(Arc::clone(&scan.collection))
        .with_keyring(runtime.keyring.clone())
        .with_tenant(runtime.tenant);
    let layout = codec.columnar_layout();
    if layout.fields.len() != scan.columns.len() {
        return Ok(None);
    }
    let visible = pointer_map(&codec, runtime.engine)?;
    let prefix = columnar::collection_prefix(codec.tenant(), scan.collection.id);
    let end = prefix_end(&prefix);
    let mut next = Some(prefix);
    let mut rows = Vec::new();
    let mut held = 0usize;
    while let Some(start) = next {
        let batch = runtime.engine.scan_keys_batch(&start, end.as_deref(), 16)?;
        next = batch.resume;
        for key in batch.keys {
            runtime.budget.check_deadline()?;
            let segment = columnar::segment_number(&key)?;
            let Some(value) = runtime.engine.get(&key)? else {
                continue;
            };
            let decoded = columnar::decode_batch(&layout, &value)?;
            if decoded.columns.len() != scan.columns.len() {
                return Ok(None);
            }
            for ordinal in 0..decoded.row_count {
                runtime.budget.check_deadline()?;
                if !pointer_live(&visible, segment, ordinal as u32) {
                    continue;
                }
                let row: Row = decoded
                    .columns
                    .iter()
                    .map(|column| column[ordinal].clone())
                    .collect();
                if let Some(filter) = &scan.filter
                    && !filter.holds(&row, &runtime.context)?
                {
                    continue;
                }
                held = held.saturating_add(row_size(&row));
                if runtime.budget.used().saturating_add(held) > runtime.budget.limit() {
                    return Ok(None);
                }
                rows.push(row);
            }
        }
    }
    Ok(Some(rows))
}

struct OwnedRowsOperator {
    rows: VecDeque<Row>,
}

impl OwnedRowsOperator {
    fn new(rows: Vec<Row>) -> OwnedRowsOperator {
        OwnedRowsOperator { rows: rows.into() }
    }
}

impl Operator for OwnedRowsOperator {
    fn next(&mut self) -> SpydResult<Option<Row>> {
        Ok(self.rows.pop_front())
    }
}

/// A hash join whose two inputs are full columnar scans.
struct ColumnarJoinOperator<'a> {
    output: VecDeque<Row>,
    held: usize,
    runtime: &'a Runtime<'a>,
}

impl<'a> ColumnarJoinOperator<'a> {
    fn try_open(
        left: &'a Plan,
        right: &'a Plan,
        kind: JoinKind,
        condition: Option<&'a Expr>,
        equal: &'a [(Expr, Expr, Collation)],
        runtime: &'a Runtime<'a>,
    ) -> SpydResult<Option<ColumnarJoinOperator<'a>>> {
        if equal.is_empty() {
            return Ok(None);
        }
        let (Plan::Scan(left_scan), Plan::Scan(right_scan)) = (left, right) else {
            return Ok(None);
        };
        let (Some(left_rows), Some(right_rows)) = (
            columnar_full_rows(left_scan, runtime)?,
            columnar_full_rows(right_scan, runtime)?,
        ) else {
            return Ok(None);
        };
        let mut table: HashMap<Vec<u8>, Vec<usize>> = HashMap::new();
        for (position, row) in right_rows.iter().enumerate() {
            let mut key = Vec::new();
            let mut has_key = true;
            for (_, expression, collation) in equal {
                let value = expression.eval(row, &runtime.context)?;
                if value.is_null() {
                    has_key = false;
                    break;
                }
                group_key_with(&mut key, &value, *collation);
            }
            if has_key {
                table.entry(key).or_default().push(position);
            }
        }
        let left_width = left_scan.columns.len();
        let right_width = right_scan.columns.len();
        let mut right_matched = vec![false; right_rows.len()];
        let mut output = VecDeque::new();
        for left_row in &left_rows {
            let mut candidates = None;
            let mut key = Vec::new();
            let mut has_key = true;
            for (expression, _, collation) in equal {
                let value = expression.eval(left_row, &runtime.context)?;
                if value.is_null() {
                    has_key = false;
                    break;
                }
                group_key_with(&mut key, &value, *collation);
            }
            if has_key {
                candidates = table.get(&key);
            }
            let mut matched = false;
            if let Some(candidates) = candidates {
                for &position in candidates {
                    let mut combined = Vec::with_capacity(left_width + right_width);
                    combined.extend_from_slice(left_row);
                    combined.extend_from_slice(&right_rows[position]);
                    if let Some(condition) = condition
                        && !condition.holds(&combined, &runtime.context)?
                    {
                        continue;
                    }
                    matched = true;
                    right_matched[position] = true;
                    if matches!(
                        kind,
                        JoinKind::Inner | JoinKind::Left | JoinKind::Right | JoinKind::Full
                    ) {
                        output.push_back(combined);
                    }
                }
            }
            match kind {
                JoinKind::Semi if matched => output.push_back(left_row.clone()),
                JoinKind::Anti if !matched => output.push_back(left_row.clone()),
                JoinKind::Left | JoinKind::Full if !matched => {
                    let mut row = left_row.clone();
                    row.resize(left_width + right_width, Value::Null);
                    output.push_back(row);
                }
                _ => {}
            }
        }
        if matches!(kind, JoinKind::Right | JoinKind::Full) {
            for (position, row) in right_rows.iter().enumerate() {
                if right_matched[position] {
                    continue;
                }
                let mut combined = vec![Value::Null; left_width];
                combined.extend_from_slice(row);
                output.push_back(combined);
            }
        }
        let mut held = 0usize;
        for row in &output {
            let size = row_size(row);
            if let Err(error) = runtime.budget.take(size) {
                runtime.budget.give_back(held);
                if matches!(
                    &error,
                    SpydError::Query(QueryError::ResourceBudgetExceeded(_))
                ) {
                    return Ok(None);
                }
                return Err(error);
            }
            held += size;
        }
        Ok(Some(ColumnarJoinOperator {
            output,
            held,
            runtime,
        }))
    }
}

impl Operator for ColumnarJoinOperator<'_> {
    fn next(&mut self) -> SpydResult<Option<Row>> {
        let Some(row) = self.output.pop_front() else {
            return Ok(None);
        };
        let size = row_size(&row);
        self.runtime.budget.give_back(size);
        self.held = self.held.saturating_sub(size);
        Ok(Some(row))
    }
}

impl Drop for ColumnarJoinOperator<'_> {
    fn drop(&mut self) {
        self.runtime.budget.give_back(self.held);
    }
}

/// A read-time rollup over rows older than each collection downsample
/// threshold. Recent rows pass through unchanged.
struct DownsampleOperator<'a> {
    input: Option<Box<dyn Operator + 'a>>,
    output: VecDeque<Row>,
    runtime: &'a Runtime<'a>,
    scan: &'a Scan,
    time_position: usize,
    group_positions: Vec<usize>,
    aggregate_positions: Vec<usize>,
    rule_aggregates: Vec<Vec<Aggregate>>,
    done: bool,
}

impl<'a> DownsampleOperator<'a> {
    fn try_open(
        scan: &'a Scan,
        input: &mut Option<Box<dyn Operator + 'a>>,
        runtime: &'a Runtime<'a>,
    ) -> SpydResult<Option<DownsampleOperator<'a>>> {
        if !scan.downsample
            || scan.collection.downsample.is_empty()
            || scan.materialized.is_some()
            || scan.needed.iter().any(|needed| !needed)
        {
            return Ok(None);
        }
        let Some(time_id) = scan.collection.primary_key.first().copied() else {
            return Ok(None);
        };
        let Some(time_position) = scan.field_ids.iter().position(|id| *id == time_id) else {
            return Ok(None);
        };
        if !matches!(
            scan.columns[time_position].ty.data_type(),
            DataType::Timestamp
        ) {
            return Ok(None);
        }
        let mut aggregate_positions = Vec::new();
        for position in 0..scan.columns.len() {
            if position == time_position
                || scan
                    .collection
                    .primary_key
                    .contains(&scan.field_ids[position])
            {
                continue;
            }
            if is_numeric_type(&scan.columns[position].ty.data_type()) {
                aggregate_positions.push(position);
            }
        }
        let mut group_positions = Vec::new();
        for position in 0..scan.columns.len() {
            if position != time_position && !aggregate_positions.contains(&position) {
                group_positions.push(position);
            }
        }
        let mut rule_aggregates = Vec::new();
        for rule in &scan.collection.downsample {
            let function = match rule.function.as_str() {
                "count" => AggregateFunction::Count,
                "sum" => AggregateFunction::Sum,
                "avg" => AggregateFunction::Avg,
                "min" => AggregateFunction::Min,
                "max" => AggregateFunction::Max,
                _ => return Ok(None),
            };
            let aggregate = aggregate_positions
                .iter()
                .map(|position| {
                    let output = match function {
                        AggregateFunction::Count => DataType::U64,
                        AggregateFunction::Avg => match scan.columns[*position].ty.data_type() {
                            DataType::Decimal { .. } => scan.columns[*position].ty.data_type(),
                            _ => DataType::F64,
                        },
                        _ => scan.columns[*position].ty.data_type(),
                    };
                    Aggregate {
                        kind: AggregateKind::Exact(function),
                        argument: None,
                        distinct: false,
                        output,
                        user_defined: None,
                    }
                })
                .collect();
            rule_aggregates.push(aggregate);
        }
        Ok(Some(DownsampleOperator {
            input: input.take(),
            output: VecDeque::new(),
            runtime,
            scan,
            time_position,
            group_positions,
            aggregate_positions,
            rule_aggregates,
            done: false,
        }))
    }

    fn run(&mut self) -> SpydResult<()> {
        if self.done {
            return Ok(());
        }
        let Some(mut input) = self.input.take() else {
            return Ok(());
        };
        let mut recent = Vec::new();
        let mut groups: Vec<DownsampleGroup> = Vec::new();
        let mut index: GroupIndex = GroupIndex::default();
        let now = self.runtime.context.now;
        while let Some(row) = input.next()? {
            let Value::Timestamp(micros) = &row[self.time_position] else {
                self.runtime.budget.take(row_size(&row))?;
                recent.push(row);
                continue;
            };
            let micros = *micros;
            let age = now.saturating_sub(micros);
            let Some(rule) = self
                .scan
                .collection
                .downsample
                .iter()
                .enumerate()
                .filter(|(_, rule)| age >= rule.after_micros)
                .max_by_key(|(_, rule)| rule.after_micros)
            else {
                self.runtime.budget.take(row_size(&row))?;
                recent.push(row);
                continue;
            };
            let (rule_index, rule) = rule;
            let bucket = micros.div_euclid(rule.per_micros) * rule.per_micros;
            let mut key = Vec::new();
            key.push(rule_index as u8);
            group_key_with(&mut key, &Value::Timestamp(bucket), Collation::Binary);
            for position in &self.group_positions {
                group_key_with(
                    &mut key,
                    &row[*position],
                    self.scan.columns[*position].collation,
                );
            }
            let slot = match index.get(&key) {
                Some(&slot) => slot,
                None => {
                    let mut template = row.clone();
                    template[self.time_position] = Value::Timestamp(bucket);
                    self.runtime.budget.take(row_size(&template))?;
                    let aggregates = &self.rule_aggregates[rule_index];
                    let accumulators = aggregates.iter().map(Accumulator::new).collect();
                    groups.push(DownsampleGroup {
                        template,
                        accumulators,
                        rule_index,
                    });
                    index.insert(key, groups.len() - 1);
                    groups.len() - 1
                }
            };
            let aggregates = &self.rule_aggregates[rule_index];
            let group = &mut groups[slot];
            for (offset, position) in self.aggregate_positions.iter().enumerate() {
                let aggregate = &aggregates[offset];
                group.accumulators[offset].add(
                    aggregate,
                    Collation::Binary,
                    Some(&row[*position]),
                    now,
                )?;
            }
        }
        self.output.extend(recent);
        for group in groups {
            let DownsampleGroup {
                mut template,
                accumulators,
                rule_index,
            } = group;
            for (offset, (position, accumulator)) in self
                .aggregate_positions
                .iter()
                .zip(accumulators)
                .enumerate()
            {
                template[*position] =
                    accumulator.finish(&self.rule_aggregates[rule_index][offset], now)?;
            }
            self.output.push_back(template);
        }
        self.done = true;
        Ok(())
    }
}

struct DownsampleGroup {
    template: Row,
    accumulators: Vec<Accumulator>,
    rule_index: usize,
}

impl Operator for DownsampleOperator<'_> {
    fn next(&mut self) -> SpydResult<Option<Row>> {
        self.run()?;
        Ok(self.output.pop_front())
    }
}

struct ScanOperator<'a> {
    runtime: &'a Runtime<'a>,
    scan: &'a Scan,
    codec: RowCodec,
    /// For a scan through an index, the index.
    index: Option<&'a IndexSchema>,
    /// The columns that a full or primary-key scan has to decode. An index
    /// scan decodes every column, because it recomputes the index entry from
    /// the row to reject an entry that a concurrent write left behind.
    decode_needed: Option<Vec<bool>>,
    next: Option<Vec<u8>>,
    end: Option<Vec<u8>>,
    buffered: VecDeque<(Vec<u8>, Vec<u8>)>,
    /// A full scan of a columnar collection walks segments, not the row
    /// pointers, and decodes each column block once.
    columnar: bool,
    /// Whether every ordinal of every segment is the row it was written as.
    ///
    /// A columnar scan proves a row live by rebuilding its row key and looking
    /// its pointer up — one store lookup for **every row**, which measured 100 of
    /// a 110 ms scan. An append-only collection needs none of that, and a segment
    /// the mutation stamp does not name needs none of it either.
    append_only: bool,
    /// The segments a write has superseded an ordinal in, or `None` when no
    /// stamp says.
    touched: Option<crate::columnar::MutationStamp>,
    segment_next: Option<Vec<u8>>,
    segment_end: Option<Vec<u8>>,
    segment_rows: VecDeque<Row>,
    predicate: Option<crate::vector::Predicate>,
    /// The scan's own filter, compiled once.
    ///
    /// The plan resolver pushes a filter into the scan so the scan can bound
    /// its index, skip segments by their zone map, and run a chunk predicate.
    /// When none of those applies the scan still evaluates the filter per row,
    /// and doing that through the compiled program rather than the tree is
    /// exactly the cost the compiler exists to remove.
    filter_program: Option<crate::compile::Program>,
    /// The policy decisions that this scan records for every row it reads:
    /// the rules of [`Scan::audit_rules`] whose `log:` holds for this
    /// statement, or none when the statement does not write the audit log.
    audit: Vec<&'a crate::plan::AuditRule>,
    /// The row keys that a full-text scan delivers, in the order that its
    /// access asks for; `None` for every other scan.
    #[allow(dead_code)]
    fulltext: Option<FullTextRows>,
    /// The rows that an ordered index scan still wants, and the rows it has
    /// accepted so far. `None` for every other scan.
    ///
    /// An ordered scan is the only scan that stops early: it reads the index
    /// in the order that the query asked for, so the first `wanted` accepted
    /// rows are the answer and nothing after them can change it. That is what
    /// makes a top-k query cost the index read of `k` rows instead of a scan
    /// of the whole table.
    ordered: Option<OrderedStop>,
    /// The segment that the last index probe read, and its bytes.
    ///
    /// An index delivers its entries in index-key order, and the rows of one
    /// segment stay adjacent in that order for a run of probes, so consecutive
    /// probes name the same segment. Reading it once and keeping it turns a
    /// store read per probe into a slice of the retained bytes.
    segment_cache: std::cell::RefCell<std::collections::BTreeMap<u64, Arc<Vec<u8>>>>,
    /// The rows a resolved batch of index entries produced, in entry order.
    resolved: VecDeque<Option<Row>>,
    /// The columns that index probes have decoded, by segment and field.
    ///
    /// A segment is immutable, so a column of it decodes to the same values
    /// every time. A probe reads one row of a few columns, and unpacking those
    /// columns is most of the probe; keeping them turns every probe after the
    /// first in a segment into an array read.
    /// The decoded columns this scan has kept, shared with the other workers
    /// of a parallel index scan.
    column_cache: ProbeColumns,
}

/// How far an ordered index scan has come, and how far it may go.
struct OrderedStop {
    /// The rows to accept before the scan stops.
    wanted: usize,
    /// The rows accepted so far.
    accepted: usize,
}

/// The row keys of a full-text scan, in the order in which the scan delivers
/// them.
#[derive(Default)]
#[allow(dead_code)]
pub(crate) struct FullTextRows {
    keys: VecDeque<Vec<u8>>,
    /// The bytes of the keys that are still held, for the memory budget.
    held: usize,
    /// Whether a key is the encoded primary key of a row (`true`) or the key
    /// of the row itself (`false`). A full-text or index scan names a row by
    /// its primary key; the secure vector scan already holds the row key of
    /// every row that it accepted.
    keys_are_primary: bool,
}

fn policy_audit_rules<'a>(
    scan: &'a Scan,
    runtime: &Runtime<'a>,
) -> SpydResult<Vec<&'a crate::plan::AuditRule>> {
    if !runtime.policy_audit {
        return Ok(Vec::new());
    }
    let mut rules = Vec::new();
    for rule in &scan.audit_rules {
        let recorded = match &rule.log {
            Some(log) => matches!(log.eval(&[], &runtime.context)?, Value::Bool(true)),
            None => rule.decision.action == RuleAction::Audit,
        };
        if recorded {
            rules.push(rule);
        }
    }
    Ok(rules)
}

/// The row work of one scan, over the context alone.
///
/// This is the part of [`accept_row`] that a worker of a parallel scan runs.
/// It reads the row and the statement context and nothing else, so it needs no
/// correlating-subquery engine and can therefore run on any thread. An audit
/// rule's counter is an `Arc<AtomicU64>`, so several workers may increment one
/// decision at the same time.
/// [`accept_row_with`], with the scan's filter already compiled.
///
/// `program` is the compiled form of `scan.filter`, or `None` to evaluate the
/// tree. The compiled form answers exactly what the tree answers — the
/// differential tests in `tests/native.rs` and the compiler's own tests require
/// it — and it is what makes a pushed-down filter cost a function call rather
/// than a tree walk per row.
fn accept_row_with_program(
    scan: &Scan,
    context: &Context<'_>,
    audit: &[&crate::plan::AuditRule],
    program: Option<&crate::compile::Program>,
    mut row: Row,
    filter_done: bool,
) -> SpydResult<Option<Row>> {
    for rule in audit {
        if rule.condition.holds(&row, context)? {
            rule.decision.matched.fetch_add(1, Ordering::Relaxed);
        }
    }
    if let Some(filter) = &scan.security_filter
        && !filter.holds(&row, context)?
    {
        return Ok(None);
    }
    for (position, mask) in &scan.masks {
        row[*position] = mask.eval(&row, context)?;
    }
    if !filter_done
        && let Some(filter) = &scan.filter
        && match program {
            Some(program) => !program.holds(&row, context)?,
            None => !filter.holds(&row, context)?,
        }
    {
        return Ok(None);
    }
    if scan.needed.iter().all(|needed| *needed) {
        return Ok(Some(row));
    }
    Ok(Some(
        row.into_iter()
            .zip(&scan.needed)
            .map(|(value, needed)| if *needed { value } else { Value::Null })
            .collect(),
    ))
}

/// Index evaluation result for a parsed [`fulltext::QueryNode`].
pub(crate) enum IndexEval {
    /// Exact set of matching primary keys mapped to their query BM25 score.
    Exact(HashMap<Vec<u8>, f64>),
    /// Candidate superset (e.g. from trigram intersection) that MUST be verified against
    /// decoded row text to prune trigram false positives and compute exact scores.
    CandidateSuperset(HashMap<Vec<u8>, f64>),
    /// Index cannot evaluate this node directly (e.g. bare negation or scan limit);
    /// callers should fall back to sequential row evaluation.
    NeedFullScan,
}

/// Evaluate `query` and optional `extra` argument once per statement for `kind`.
///
/// Returns `Ok(None)` if non-text inputs require falling back to per-row evaluation,
/// `Ok(Some(None))` when the query cleanly matches zero rows, or `Ok(Some(Some(node)))`.
pub(crate) fn resolve_fulltext_query_node(
    runtime: &Runtime<'_>,
    query: &Expr,
    extra: Option<&Expr>,
    kind: crate::plan::FullTextKind,
) -> SpydResult<Option<Option<fulltext::QueryNode>>> {
    let value = query.eval(&[], &runtime.context)?;
    if matches!(value, Value::Null) {
        return Ok(Some(None));
    }
    let Some(text) = fulltext::text_of(&value) else {
        return Ok(None);
    };
    match kind {
        crate::plan::FullTextKind::Match => match fulltext::parse_query(text) {
            Ok(parsed) => Ok(Some(parsed)),
            Err(_) => Ok(Some(None)),
        },
        crate::plan::FullTextKind::ShouldMatch => {
            let Some(extra_expr) = extra else {
                return Ok(None);
            };
            let extra_val = extra_expr.eval(&[], &runtime.context)?;
            if matches!(extra_val, Value::Null) {
                return Ok(Some(None));
            }
            let min_match = match crate::types::Number::of(&extra_val) {
                Some(crate::types::Number::Integer(n)) if n >= 1 => {
                    usize::try_from(n).unwrap_or(fulltext::MAX_QUERY_CLAUSES)
                }
                _ => {
                    return Err(QueryError::TypeError(
                        "`should_match` minimum match count must be a positive whole number"
                            .to_owned(),
                    )
                    .into());
                }
            };
            Ok(Some(fulltext::parse_query_with_min_match(
                text,
                Some(min_match),
            )?))
        }
        crate::plan::FullTextKind::PhraseMatch => {
            let slop = match extra {
                None => 0u32,
                Some(extra_expr) => {
                    let extra_val = extra_expr.eval(&[], &runtime.context)?;
                    if matches!(extra_val, Value::Null) {
                        return Ok(Some(None));
                    }
                    match crate::types::Number::of(&extra_val) {
                        Some(crate::types::Number::Integer(s)) if s >= 0 => {
                            u32::try_from(s).unwrap_or(u32::MAX)
                        }
                        _ => {
                            return Err(QueryError::TypeError(
                                "`phrase_match` slop must be a non-negative integer".to_owned(),
                            )
                            .into());
                        }
                    }
                }
            };
            if slop > fulltext::MAX_PHRASE_SLOP {
                return Err(QueryError::TypeError(format!(
                    "phrase slop {slop} exceeds maximum {}",
                    fulltext::MAX_PHRASE_SLOP
                ))
                .into());
            }
            let terms: Vec<String> = fulltext::tokenize_natural(text)
                .into_iter()
                .map(|t| t.term)
                .collect();
            if terms.is_empty() {
                return Ok(Some(None));
            }
            if terms.len() > fulltext::MAX_PHRASE_TERMS {
                return Err(QueryError::TypeError(format!(
                    "phrase has {} terms, exceeding maximum {}",
                    terms.len(),
                    fulltext::MAX_PHRASE_TERMS
                ))
                .into());
            }
            Ok(Some(Some(fulltext::QueryNode::Phrase {
                terms,
                slop,
                boost: 1.0,
            })))
        }
        crate::plan::FullTextKind::FuzzyMatch => {
            let max_dist = match extra {
                None => None,
                Some(extra_expr) => {
                    let extra_val = extra_expr.eval(&[], &runtime.context)?;
                    if matches!(extra_val, Value::Null) {
                        return Ok(Some(None));
                    }
                    match crate::types::Number::of(&extra_val) {
                        Some(crate::types::Number::Integer(d)) if d >= 0 => {
                            Some(usize::try_from(d).unwrap_or(usize::MAX))
                        }
                        _ => {
                            return Err(QueryError::TypeError(
                                "`fuzzy_match` edit distance must be a non-negative whole number"
                                    .to_owned(),
                            )
                            .into());
                        }
                    }
                }
            };
            Ok(Some(fulltext::build_fuzzy_query_node(text, max_dist)?))
        }
        crate::plan::FullTextKind::PartialMatch => match fulltext::parse_partial_query(text) {
            Ok(parsed) => Ok(Some(parsed)),
            Err(_) => Ok(Some(None)),
        },
    }
}

const MAX_WILDCARD_PREFIX_TERMS: usize = 4_096;

fn intersect_trigram_postings(
    runtime: &Runtime<'_>,
    tri_prefix: &[u8],
    tris: &[String],
    read: &mut usize,
) -> SpydResult<Option<Vec<Vec<u8>>>> {
    if tris.is_empty() {
        return Ok(None);
    }
    let mut current: Option<Vec<Vec<u8>>> = None;
    for tri in tris {
        let start = fulltext::natural_term_prefix(tri_prefix, tri);
        let end = prefix_end(&start);
        let mut found: Vec<Vec<u8>> = Vec::new();
        let mut next = Some(start);
        while let Some(at) = next {
            runtime.budget.check_deadline()?;
            let batch = runtime.engine.scan_batch(&at, end.as_deref(), SCAN_BATCH)?;
            next = batch.resume;
            for (key, _) in &batch.entries {
                check_postings_budget(read)?;
                let (_, primary) = fulltext::parse_natural_posting_key(key, tri_prefix)?;
                found.push(primary.to_vec());
            }
        }
        if found.is_empty() {
            return Ok(Some(Vec::new()));
        }
        found.sort_unstable();
        found.dedup();
        current = Some(match current {
            None => found,
            Some(prev) => {
                let mut kept = Vec::with_capacity(prev.len().min(found.len()));
                let (mut i, mut j) = (0usize, 0usize);
                while i < prev.len() && j < found.len() {
                    match prev[i].cmp(&found[j]) {
                        std::cmp::Ordering::Less => i += 1,
                        std::cmp::Ordering::Greater => j += 1,
                        std::cmp::Ordering::Equal => {
                            kept.push(prev[i].clone());
                            i += 1;
                            j += 1;
                        }
                    }
                }
                kept
            }
        });
        if current.as_ref().is_some_and(Vec::is_empty) {
            return Ok(Some(Vec::new()));
        }
    }
    Ok(current)
}

fn check_postings_budget(read: &mut usize) -> SpydResult<()> {
    *read = read.saturating_add(1);
    if *read > fulltext::MAX_POSTINGS_PER_QUERY {
        return Err(QueryError::ResourceBudgetExceeded(format!(
            "the full-text query reads more than the {} postings that one query may; name fewer \
             or rarer words",
            fulltext::MAX_POSTINGS_PER_QUERY
        ))
        .into());
    }
    Ok(())
}

fn scan_natural_summary_postings(
    runtime: &Runtime<'_>,
    prefix: &[u8],
    term: &str,
    index: &IndexSchema,
    read: &mut usize,
) -> SpydResult<HashMap<Vec<u8>, (u32, u32)>> {
    runtime.budget.check_deadline()?;
    let start = fulltext::natural_term_prefix(prefix, term);
    let end = prefix_end(&start);
    let mut found = HashMap::new();
    let mut next = Some(start);
    while let Some(at) = next {
        runtime.budget.check_deadline()?;
        let batch = runtime.engine.scan_batch(&at, end.as_deref(), SCAN_BATCH)?;
        next = batch.resume;
        for (key, value) in &batch.entries {
            check_postings_budget(read)?;
            let (found_term, primary) = fulltext::parse_natural_posting_key(key, prefix)?;
            if found_term != term {
                return Err(SpydError::Corruption(format!(
                    "the full-text index `{}` holds the posting of `{found_term}` under `{term}`",
                    index.name
                )));
            }
            let (length, freq) = fulltext::posting_summary(value)?;
            found.insert(primary.to_vec(), (length, freq));
        }
    }
    Ok(found)
}

type PositionPostingMap = HashMap<Vec<u8>, (u32, Vec<u32>)>;

fn scan_natural_position_postings(
    runtime: &Runtime<'_>,
    prefix: &[u8],
    term: &str,
    index: &IndexSchema,
    read: &mut usize,
) -> SpydResult<PositionPostingMap> {
    runtime.budget.check_deadline()?;
    let start = fulltext::natural_term_prefix(prefix, term);
    let end = prefix_end(&start);
    let mut found = HashMap::new();
    let mut next = Some(start);
    while let Some(at) = next {
        runtime.budget.check_deadline()?;
        let batch = runtime.engine.scan_batch(&at, end.as_deref(), SCAN_BATCH)?;
        next = batch.resume;
        for (key, value) in &batch.entries {
            check_postings_budget(read)?;
            let (found_term, primary) = fulltext::parse_natural_posting_key(key, prefix)?;
            if found_term != term {
                return Err(SpydError::Corruption(format!(
                    "the full-text index `{}` holds the posting of `{found_term}` under `{term}`",
                    index.name
                )));
            }
            let (length, positions) = fulltext::decode_posting(value)?;
            found.insert(primary.to_vec(), (length, positions));
        }
    }
    Ok(found)
}

/// Evaluate `node` against `(index, field_ordinal)` natural/folded postings without
/// reading row payloads.
pub(crate) fn eval_fulltext_index_node(
    runtime: &Runtime<'_>,
    codec: &RowCodec,
    index: &IndexSchema,
    field_ordinal: Option<u8>,
    corpus: fulltext::Corpus,
    node: &fulltext::QueryNode,
    read: &mut usize,
) -> SpydResult<IndexEval> {
    runtime.budget.check_deadline()?;
    let nat_prefix = fulltext::postings_prefix_for(codec, index, field_ordinal);
    let fold_prefix = fulltext::folded_postings_prefix_for(codec, index, field_ordinal);
    match node {
        fulltext::QueryNode::Term { natural, boost, .. } => {
            let found = scan_natural_summary_postings(runtime, &nat_prefix, natural, index, read)?;
            let df = found.len() as u64;
            let mut out = HashMap::with_capacity(found.len());
            for (primary, (doc_len, tf)) in found {
                let s = fulltext::bm25_term(corpus, doc_len, tf, df) * *boost;
                out.insert(primary, s);
            }
            Ok(IndexEval::Exact(out))
        }
        fulltext::QueryNode::Phrase { terms, slop, boost } => {
            if terms.is_empty() {
                return Ok(IndexEval::Exact(HashMap::new()));
            }
            if terms.len() == 1 {
                let found =
                    scan_natural_position_postings(runtime, &nat_prefix, &terms[0], index, read)?;
                let df = found.len() as u64;
                let mut out = HashMap::with_capacity(found.len());
                for (primary, (doc_len, pos)) in found {
                    if !pos.is_empty() {
                        let s = fulltext::bm25_term(corpus, doc_len, pos.len() as u32, df)
                            * *boost
                            * 1.5;
                        out.insert(primary, s);
                    }
                }
                return Ok(IndexEval::Exact(out));
            }
            // Intersect candidate keys via compact summary postings first so we only
            // decode delta-encoded positions for rows containing every phrase term.
            let mut common: Option<HashMap<Vec<u8>, u32>> = None;
            let mut unique_terms: Vec<&str> = Vec::with_capacity(terms.len());
            for t in terms {
                if !unique_terms.contains(&t.as_str()) {
                    unique_terms.push(t.as_str());
                }
            }
            for term in &unique_terms {
                let summary =
                    scan_natural_summary_postings(runtime, &nat_prefix, term, index, read)?;
                if summary.is_empty() {
                    return Ok(IndexEval::Exact(HashMap::new()));
                }
                common = Some(match common {
                    None => summary.into_iter().map(|(k, (len, _))| (k, len)).collect(),
                    Some(prev) => prev
                        .into_iter()
                        .filter(|(k, _)| summary.contains_key(k))
                        .collect(),
                });
                if common.as_ref().is_some_and(HashMap::is_empty) {
                    return Ok(IndexEval::Exact(HashMap::new()));
                }
            }
            let candidates = common.unwrap_or_default();
            let mut term_positions: HashMap<&str, Vec<u32>> =
                HashMap::with_capacity(unique_terms.len());
            let mut hits: Vec<(Vec<u8>, u32, u32)> = Vec::new();
            for (primary, doc_len) in candidates {
                runtime.budget.check_deadline()?;
                term_positions.clear();
                let mut ok = true;
                for &u_term in &unique_terms {
                    check_postings_budget(read)?;
                    let k = fulltext::natural_posting_key(&nat_prefix, u_term, &primary);
                    let Some(raw_val) = runtime.engine.get(&k)? else {
                        ok = false;
                        break;
                    };
                    let (_, pos) = fulltext::decode_posting(&raw_val)?;
                    term_positions.insert(u_term, pos);
                }
                if !ok {
                    continue;
                }
                let slices: Vec<&[u32]> = terms
                    .iter()
                    .filter_map(|t| term_positions.get(t.as_str()).map(Vec::as_slice))
                    .collect();
                if slices.len() != terms.len() {
                    continue;
                }
                let occ = fulltext::phrase_occurrences(&slices, *slop);
                if occ > 0 {
                    hits.push((primary, doc_len, occ));
                }
            }
            let df = hits.len() as u64;
            let mut out = HashMap::with_capacity(hits.len());
            for (primary, doc_len, occ) in hits {
                let s = fulltext::bm25_term(corpus, doc_len, occ, df) * *boost * 1.5;
                out.insert(primary, s);
            }
            Ok(IndexEval::Exact(out))
        }
        fulltext::QueryNode::Prefix { prefix, boost } => {
            if prefix.is_empty() {
                return Ok(IndexEval::Exact(HashMap::new()));
            }
            let start = fulltext::natural_prefix_start(&fold_prefix, prefix);
            let end = prefix_end(&start);
            let mut out: HashMap<Vec<u8>, f64> = HashMap::new();
            let mut current_term: Option<String> = None;
            let mut current_rows: Vec<(Vec<u8>, u32, u32)> = Vec::new();
            let flush = |rows: &mut Vec<(Vec<u8>, u32, u32)>, out: &mut HashMap<Vec<u8>, f64>| {
                if rows.is_empty() {
                    return;
                }
                let df = rows.len() as u64;
                for (primary, doc_len, tf) in rows.drain(..) {
                    let s = fulltext::bm25_term(corpus, doc_len, tf, df) * *boost;
                    out.entry(primary)
                        .and_modify(|prev| *prev = prev.max(s))
                        .or_insert(s);
                }
            };
            let mut next = Some(start);
            while let Some(at) = next {
                runtime.budget.check_deadline()?;
                let batch = runtime.engine.scan_batch(&at, end.as_deref(), SCAN_BATCH)?;
                next = batch.resume;
                for (key, value) in &batch.entries {
                    check_postings_budget(read)?;
                    let (found_term, primary) =
                        fulltext::parse_natural_posting_key(key, &fold_prefix)?;
                    if !found_term.starts_with(prefix.as_str()) {
                        continue;
                    }
                    if current_term.as_deref() != Some(found_term) {
                        flush(&mut current_rows, &mut out);
                        current_term = Some(found_term.to_owned());
                    }
                    let (doc_len, tf) = fulltext::posting_summary(value)?;
                    current_rows.push((primary.to_vec(), doc_len, tf));
                }
            }
            flush(&mut current_rows, &mut out);
            Ok(IndexEval::Exact(out))
        }
        fulltext::QueryNode::Fuzzy {
            term,
            max_distance,
            boost,
        } => {
            if *max_distance == 0 {
                let found =
                    scan_natural_summary_postings(runtime, &fold_prefix, term, index, read)?;
                let df = found.len() as u64;
                let mut out = HashMap::with_capacity(found.len());
                for (primary, (doc_len, tf)) in found {
                    let s = fulltext::bm25_term(corpus, doc_len, tf, df) * *boost;
                    out.insert(primary, s);
                }
                return Ok(IndexEval::Exact(out));
            }
            let target_chars = term.chars().count();
            let mut seek = fold_prefix.clone();
            let end = prefix_end(&fold_prefix);
            let mut scanned_terms = 0usize;
            let mut matched_terms = 0usize;
            let mut best_scores: HashMap<Vec<u8>, f64> = HashMap::new();
            loop {
                runtime.budget.check_deadline()?;
                let batch = runtime.engine.scan_batch(&seek, end.as_deref(), 1)?;
                let Some((first_key, _)) = batch.entries.first() else {
                    break;
                };
                let (cand_ref, _) = fulltext::parse_natural_posting_key(first_key, &fold_prefix)?;
                let cand_term = cand_ref.to_owned();
                scanned_terms += 1;
                if scanned_terms > fulltext::MAX_FUZZY_TERMS_SCANNED {
                    return Ok(IndexEval::NeedFullScan);
                }
                if cand_term.chars().count().abs_diff(target_chars) <= *max_distance
                    && let Some(dist) = crate::text_analysis::damerau_levenshtein_bounded(
                        &cand_term,
                        term,
                        *max_distance,
                    )
                {
                    matched_terms += 1;
                    if matched_terms > fulltext::MAX_FUZZY_EXPANSIONS {
                        return Ok(IndexEval::NeedFullScan);
                    }
                    let found = scan_natural_summary_postings(
                        runtime,
                        &fold_prefix,
                        &cand_term,
                        index,
                        read,
                    )?;
                    let df = found.len() as u64;
                    let sim = 1.0 / (1.0 + dist as f64);
                    for (primary, (doc_len, tf)) in found {
                        let s = sim * fulltext::bm25_term(corpus, doc_len, tf, df) * *boost;
                        best_scores
                            .entry(primary)
                            .and_modify(|prev| {
                                if s > *prev {
                                    *prev = s;
                                }
                            })
                            .or_insert(s);
                    }
                }
                let term_prefix = fulltext::natural_term_prefix(&fold_prefix, &cand_term);
                let Some(next_seek) = prefix_end(&term_prefix) else {
                    break;
                };
                if let Some(ref end_key) = end
                    && next_seek >= *end_key
                {
                    break;
                }
                seek = next_seek;
            }
            Ok(IndexEval::Exact(best_scores))
        }
        fulltext::QueryNode::Wildcard { pattern, boost } => {
            let lead: String = pattern
                .chars()
                .take_while(|&c| c != '*' && c != '?')
                .collect();
            let lead_chars = lead.chars().count();
            if lead_chars >= 2 || !lead.is_empty() {
                let tris = fulltext::wildcard_literal_trigrams(pattern);
                if lead_chars >= 2 || tris.is_empty() {
                    let max_terms = if lead_chars >= 2 {
                        usize::MAX
                    } else {
                        MAX_WILDCARD_PREFIX_TERMS
                    };
                    let start = fulltext::natural_prefix_start(&fold_prefix, &lead);
                    let end = prefix_end(&start);
                    let mut out: HashMap<Vec<u8>, f64> = HashMap::new();
                    let mut current_term: Option<String> = None;
                    let mut current_rows: Vec<(Vec<u8>, u32, u32)> = Vec::new();
                    let mut scanned_terms = 0usize;
                    let flush = |rows: &mut Vec<(Vec<u8>, u32, u32)>,
                                 out: &mut HashMap<Vec<u8>, f64>| {
                        if rows.is_empty() {
                            return;
                        }
                        let df = rows.len() as u64;
                        for (primary, doc_len, tf) in rows.drain(..) {
                            let s = fulltext::bm25_term(corpus, doc_len, tf, df) * *boost * 0.7;
                            out.entry(primary)
                                .and_modify(|prev| *prev = prev.max(s))
                                .or_insert(s);
                        }
                    };
                    let mut next = Some(start);
                    while let Some(at) = next {
                        runtime.budget.check_deadline()?;
                        let batch = runtime.engine.scan_batch(&at, end.as_deref(), SCAN_BATCH)?;
                        next = batch.resume;
                        for (key, value) in &batch.entries {
                            check_postings_budget(read)?;
                            let (found_term, primary) =
                                fulltext::parse_natural_posting_key(key, &fold_prefix)?;
                            if current_term.as_deref() != Some(found_term) {
                                flush(&mut current_rows, &mut out);
                                current_term = Some(found_term.to_owned());
                                scanned_terms += 1;
                                if scanned_terms > max_terms {
                                    return Ok(IndexEval::NeedFullScan);
                                }
                            }
                            if !fulltext::wildcard_matches(pattern, found_term) {
                                continue;
                            }
                            let (doc_len, tf) = fulltext::posting_summary(value)?;
                            current_rows.push((primary.to_vec(), doc_len, tf));
                        }
                    }
                    flush(&mut current_rows, &mut out);
                    return Ok(IndexEval::Exact(out));
                }
            }
            let tris = fulltext::wildcard_literal_trigrams(pattern);
            if tris.is_empty() || !fulltext::has_trigram_postings(runtime.engine, codec, index)? {
                return Ok(IndexEval::NeedFullScan);
            }
            let tri_prefix = fulltext::trigram_postings_prefix_for(codec, index, field_ordinal);
            let Some(pks) = intersect_trigram_postings(runtime, &tri_prefix, &tris, read)? else {
                return Ok(IndexEval::NeedFullScan);
            };
            if pks.is_empty() {
                return Ok(IndexEval::Exact(HashMap::new()));
            }
            let mut out = HashMap::with_capacity(pks.len());
            for pk in pks {
                out.insert(pk, 0.7 * *boost);
            }
            Ok(IndexEval::CandidateSuperset(out))
        }
        fulltext::QueryNode::Partial {
            raw,
            natural,
            boost,
        } => {
            let raw_chars = raw.chars().count();
            let mut scores: HashMap<Vec<u8>, f64> = HashMap::new();

            let nat_found =
                scan_natural_summary_postings(runtime, &nat_prefix, natural, index, read)?;
            let nat_df = nat_found.len() as u64;
            for (primary, (doc_len, tf)) in nat_found {
                let s = fulltext::bm25_term(corpus, doc_len, tf, nat_df) * *boost;
                scores
                    .entry(primary)
                    .and_modify(|prev| *prev = prev.max(s))
                    .or_insert(s);
            }
            if raw != natural {
                let fold_found =
                    scan_natural_summary_postings(runtime, &fold_prefix, raw, index, read)?;
                let fold_df = fold_found.len() as u64;
                for (primary, (doc_len, tf)) in fold_found {
                    let s = fulltext::bm25_term(corpus, doc_len, tf, fold_df) * *boost;
                    scores
                        .entry(primary)
                        .and_modify(|prev| *prev = prev.max(s))
                        .or_insert(s);
                }
            }
            if raw_chars <= 1 {
                return Ok(IndexEval::Exact(scores));
            }

            let start = fulltext::natural_prefix_start(&fold_prefix, raw);
            let end = prefix_end(&start);
            let mut current_term: Option<String> = None;
            let mut current_rows: Vec<(Vec<u8>, u32, u32)> = Vec::new();
            let flush = |term: Option<&str>,
                         rows: &mut Vec<(Vec<u8>, u32, u32)>,
                         scores: &mut HashMap<Vec<u8>, f64>| {
                let Some(term) = term else {
                    rows.clear();
                    return;
                };
                if rows.is_empty() || term == raw {
                    rows.clear();
                    return;
                }
                let cand_chars = term.chars().count().max(raw_chars);
                let tier_weight = 0.75 * ((raw_chars as f64) / (cand_chars as f64)).powf(0.25);
                let df = rows.len() as u64;
                for (primary, doc_len, tf) in rows.drain(..) {
                    let s = fulltext::bm25_term(corpus, doc_len, tf, df) * tier_weight * *boost;
                    scores
                        .entry(primary)
                        .and_modify(|prev| *prev = prev.max(s))
                        .or_insert(s);
                }
            };
            let mut next = Some(start);
            while let Some(at) = next {
                runtime.budget.check_deadline()?;
                let batch = runtime.engine.scan_batch(&at, end.as_deref(), SCAN_BATCH)?;
                next = batch.resume;
                for (key, value) in &batch.entries {
                    check_postings_budget(read)?;
                    let (found_term, primary) =
                        fulltext::parse_natural_posting_key(key, &fold_prefix)?;
                    if !found_term.starts_with(raw.as_str()) {
                        continue;
                    }
                    if current_term.as_deref() != Some(found_term) {
                        flush(current_term.as_deref(), &mut current_rows, &mut scores);
                        current_term = Some(found_term.to_owned());
                    }
                    let (doc_len, tf) = fulltext::posting_summary(value)?;
                    current_rows.push((primary.to_vec(), doc_len, tf));
                }
            }
            flush(current_term.as_deref(), &mut current_rows, &mut scores);

            if raw_chars == 2 {
                return Ok(IndexEval::Exact(scores));
            }
            if !fulltext::has_trigram_postings(runtime.engine, codec, index)? {
                return Ok(IndexEval::NeedFullScan);
            }
            let tris = fulltext::trigrams_of(raw);
            if tris.is_empty() {
                return Ok(IndexEval::Exact(scores));
            }
            let tri_prefix = fulltext::trigram_postings_prefix_for(codec, index, field_ordinal);
            let Some(tri_pks) = intersect_trigram_postings(runtime, &tri_prefix, &tris, read)?
            else {
                return Ok(IndexEval::NeedFullScan);
            };
            let mut had_unverified = false;
            for pk in tri_pks {
                scores.entry(pk).or_insert_with(|| {
                    had_unverified = true;
                    0.45 * *boost
                });
            }
            if had_unverified {
                Ok(IndexEval::CandidateSuperset(scores))
            } else {
                Ok(IndexEval::Exact(scores))
            }
        }
        fulltext::QueryNode::And(items) => {
            let mut positives = Vec::new();
            let mut negatives = Vec::new();
            for item in items {
                if let fulltext::QueryNode::Not(inner) = item {
                    negatives.push(inner.as_ref());
                } else {
                    positives.push(item);
                }
            }
            if positives.is_empty() {
                return Ok(IndexEval::NeedFullScan);
            }
            let mut acc: Option<HashMap<Vec<u8>, f64>> = None;
            let mut is_superset = false;
            for pos in positives {
                let (map, sup) = match eval_fulltext_index_node(
                    runtime,
                    codec,
                    index,
                    field_ordinal,
                    corpus,
                    pos,
                    read,
                )? {
                    IndexEval::NeedFullScan => return Ok(IndexEval::NeedFullScan),
                    IndexEval::Exact(map) => (map, false),
                    IndexEval::CandidateSuperset(map) => (map, true),
                };
                is_superset |= sup;
                if map.is_empty() {
                    return Ok(IndexEval::Exact(HashMap::new()));
                }
                acc = Some(match acc {
                    None => map,
                    Some(prev) => {
                        let mut kept = HashMap::with_capacity(prev.len().min(map.len()));
                        for (k, s1) in prev {
                            if let Some(s2) = map.get(&k) {
                                kept.insert(k, s1 + s2);
                            }
                        }
                        kept
                    }
                });
                if acc.as_ref().is_some_and(HashMap::is_empty) {
                    return Ok(IndexEval::Exact(HashMap::new()));
                }
            }
            let mut acc = acc.unwrap_or_default();
            for neg in negatives {
                match eval_fulltext_index_node(
                    runtime,
                    codec,
                    index,
                    field_ordinal,
                    corpus,
                    neg,
                    read,
                )? {
                    IndexEval::Exact(excluded) => {
                        for k in excluded.keys() {
                            acc.remove(k);
                        }
                    }
                    IndexEval::CandidateSuperset(_) => {
                        is_superset = true;
                    }
                    IndexEval::NeedFullScan => return Ok(IndexEval::NeedFullScan),
                }
            }
            if acc.is_empty() {
                Ok(IndexEval::Exact(acc))
            } else if is_superset {
                Ok(IndexEval::CandidateSuperset(acc))
            } else {
                Ok(IndexEval::Exact(acc))
            }
        }
        fulltext::QueryNode::Or(items) => {
            let mut out: HashMap<Vec<u8>, f64> = HashMap::new();
            let mut is_superset = false;
            for item in items {
                match eval_fulltext_index_node(
                    runtime,
                    codec,
                    index,
                    field_ordinal,
                    corpus,
                    item,
                    read,
                )? {
                    IndexEval::NeedFullScan => return Ok(IndexEval::NeedFullScan),
                    IndexEval::Exact(map) => {
                        for (k, s) in map {
                            out.entry(k).and_modify(|prev| *prev += s).or_insert(s);
                        }
                    }
                    IndexEval::CandidateSuperset(map) => {
                        is_superset = true;
                        for (k, s) in map {
                            out.entry(k).and_modify(|prev| *prev += s).or_insert(s);
                        }
                    }
                }
            }
            if out.is_empty() || !is_superset {
                Ok(IndexEval::Exact(out))
            } else {
                Ok(IndexEval::CandidateSuperset(out))
            }
        }
        fulltext::QueryNode::Should {
            clauses,
            min_should_match,
        } => {
            let mut agg: HashMap<Vec<u8>, (usize, f64)> = HashMap::new();
            let mut is_superset = false;
            for clause in clauses {
                if matches!(clause, fulltext::QueryNode::Not(_)) {
                    return Ok(IndexEval::NeedFullScan);
                }
                match eval_fulltext_index_node(
                    runtime,
                    codec,
                    index,
                    field_ordinal,
                    corpus,
                    clause,
                    read,
                )? {
                    IndexEval::NeedFullScan => return Ok(IndexEval::NeedFullScan),
                    IndexEval::Exact(map) => {
                        for (k, s) in map {
                            agg.entry(k)
                                .and_modify(|(hits, total)| {
                                    *hits += 1;
                                    *total += s;
                                })
                                .or_insert((1, s));
                        }
                    }
                    IndexEval::CandidateSuperset(map) => {
                        is_superset = true;
                        for (k, s) in map {
                            agg.entry(k)
                                .and_modify(|(hits, total)| {
                                    *hits += 1;
                                    *total += s;
                                })
                                .or_insert((1, s));
                        }
                    }
                }
            }
            let out: HashMap<Vec<u8>, f64> = agg
                .into_iter()
                .filter_map(|(k, (hits, total))| (hits >= *min_should_match).then_some((k, total)))
                .collect();
            if out.is_empty() || !is_superset {
                Ok(IndexEval::Exact(out))
            } else {
                Ok(IndexEval::CandidateSuperset(out))
            }
        }
        fulltext::QueryNode::Not(_) => Ok(IndexEval::NeedFullScan),
    }
}

/// Collect `(documents, total_frequency)` for every folded term starting with `prefix`
/// from an index slot (`0x06`/`0x07`). Used for global autocomplete `suggest`.
pub(crate) fn prefix_term_counts_from_index(
    runtime: &Runtime<'_>,
    codec: &RowCodec,
    index: &IndexSchema,
    field_ordinal: Option<u8>,
    prefix: &str,
    read: &mut usize,
) -> SpydResult<HashMap<String, (u64, u64)>> {
    let mut counts: HashMap<String, (u64, u64)> = HashMap::new();
    if prefix.is_empty() {
        return Ok(counts);
    }
    let fold_prefix = fulltext::folded_postings_prefix_for(codec, index, field_ordinal);
    let start = fulltext::natural_prefix_start(&fold_prefix, prefix);
    let end = prefix_end(&start);
    let mut next = Some(start);
    while let Some(at) = next {
        runtime.budget.check_deadline()?;
        let batch = runtime.engine.scan_batch(&at, end.as_deref(), SCAN_BATCH)?;
        next = batch.resume;
        for (key, value) in &batch.entries {
            check_postings_budget(read)?;
            let (found_term, _) = fulltext::parse_natural_posting_key(key, &fold_prefix)?;
            if !found_term.starts_with(prefix) {
                continue;
            }
            let (_, tf) = fulltext::posting_summary(value)?;
            counts
                .entry(found_term.to_owned())
                .and_modify(|(docs, freq)| {
                    *docs = docs.saturating_add(1);
                    *freq = freq.saturating_add(u64::from(tf));
                })
                .or_insert((1, u64::from(tf)));
        }
    }
    Ok(counts)
}

fn order_fulltext_candidates(
    candidates: HashMap<Vec<u8>, f64>,
    rank: Option<bool>,
    runtime: &Runtime<'_>,
) -> SpydResult<FullTextRows> {
    let held = candidates.keys().map(|key| key.len() + 24).sum::<usize>();
    runtime.budget.take(held)?;
    let mut ordered: Vec<(Vec<u8>, f64)> = candidates.into_iter().collect();
    match rank {
        None => ordered.sort_unstable_by(|a, b| a.0.cmp(&b.0)),
        Some(true) => {
            ordered.sort_unstable_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)))
        }
        Some(false) => {
            ordered.sort_unstable_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(&b.0)))
        }
    }
    Ok(FullTextRows {
        keys: ordered.into_iter().map(|(key, _)| key).collect(),
        held,
        keys_are_primary: true,
    })
}

/// The row keys that the postings of `(index, field_ordinal)` answer for `query`,
/// or `None` when the scan must read every row directly.
#[allow(clippy::too_many_arguments)]
pub(crate) fn fulltext_rows(
    scan: &Scan,
    runtime: &Runtime<'_>,
    codec: &RowCodec,
    index: &IndexSchema,
    field_ordinal: Option<u8>,
    query: &Expr,
    extra: Option<&Expr>,
    kind: crate::plan::FullTextKind,
    rank: Option<bool>,
) -> SpydResult<Option<FullTextRows>> {
    // A row policy, mask, or audit rule makes the scan read every row directly.
    if scan.security_filter.is_some() || !scan.masks.is_empty() || !scan.audit_rules.is_empty() {
        return Ok(None);
    }
    let Some(parsed_opt) = resolve_fulltext_query_node(runtime, query, extra, kind)? else {
        return Ok(None);
    };
    let has_natural = fulltext::has_natural_postings(runtime.engine, codec, index)?;
    let corpus = fulltext::corpus_of_slot(runtime.engine, codec, index, field_ordinal)?;
    if !has_natural {
        if corpus.is_none() {
            if !has_rows(runtime, codec)? {
                return Ok(Some(FullTextRows::default()));
            }
            if rank.is_some() {
                return Err(SpydError::Corruption(format!(
                    "the full-text index `{}` holds rows but no corpus, so it cannot order them \
                     by score; rebuild the index",
                    index.name
                )));
            }
        }
        return Ok(None);
    }
    let Some(corpus) = corpus else {
        // An active natural/multi-field index whose slot has no corpus (e.g. every
        // row has NULL in this field) matches no row.
        return Ok(Some(FullTextRows::default()));
    };
    let Some(parsed) = parsed_opt else {
        return Ok(Some(FullTextRows::default()));
    };
    let mut read = 0usize;
    match eval_fulltext_index_node(
        runtime,
        codec,
        index,
        field_ordinal,
        corpus,
        &parsed,
        &mut read,
    )? {
        IndexEval::NeedFullScan => Ok(None),
        IndexEval::Exact(candidates) => {
            Ok(Some(order_fulltext_candidates(candidates, rank, runtime)?))
        }
        IndexEval::CandidateSuperset(candidates) => {
            let verified = verify_fulltext_superset(
                runtime,
                codec,
                index,
                field_ordinal,
                candidates,
                &parsed,
            )?;
            Ok(Some(order_fulltext_candidates(verified, rank, runtime)?))
        }
    }
}

fn verify_fulltext_superset(
    runtime: &Runtime<'_>,
    codec: &RowCodec,
    index: &IndexSchema,
    field_ordinal: Option<u8>,
    candidates: HashMap<Vec<u8>, f64>,
    parsed: &fulltext::QueryNode,
) -> SpydResult<HashMap<Vec<u8>, f64>> {
    if candidates.is_empty() {
        return Ok(HashMap::new());
    }
    let Some(&field_id) = (match field_ordinal {
        Some(ord) => index.fields.get(ord as usize),
        None => index.fields.first(),
    }) else {
        return Ok(HashMap::new());
    };
    let field_pos = codec.position(field_id);
    let mut needed = vec![false; codec.fields.len()];
    for &pk_pos in &codec.key {
        if let Some(slot) = needed.get_mut(pk_pos) {
            *slot = true;
        }
    }
    if let Some(slot) = needed.get_mut(field_pos) {
        *slot = true;
    }
    let mut verified = HashMap::with_capacity(candidates.len());
    for (pk, _) in candidates {
        runtime.budget.check_deadline()?;
        let row_key = codec.row_key_from_primary(&pk)?;
        let Some(raw) = runtime.engine.get(&row_key)? else {
            continue;
        };
        let row = codec.decode_stored(runtime.engine, &row_key, &raw, Some(&needed))?;
        let Some(text) = row.get(field_pos).and_then(fulltext::text_of) else {
            continue;
        };
        let analyzed = fulltext::analyze_rich(text);
        let (ok, score) = fulltext::eval_rich_analyzed(&analyzed, parsed);
        if ok {
            verified.insert(pk, score);
        }
    }
    Ok(verified)
}

/// Multi-field full-text index execution backing `Access::MultiFullText`.
pub(crate) fn multi_fulltext_rows(
    scan: &Scan,
    runtime: &Runtime<'_>,
    codec: &RowCodec,
    fields: &[crate::plan::MultiFullTextField],
    query: &Expr,
    rank: Option<bool>,
) -> SpydResult<Option<FullTextRows>> {
    if scan.security_filter.is_some() || !scan.masks.is_empty() || !scan.audit_rules.is_empty() {
        return Ok(None);
    }
    let value = query.eval(&[], &runtime.context)?;
    if matches!(value, Value::Null) {
        return Ok(Some(FullTextRows::default()));
    }
    let Some(text) = fulltext::text_of(&value) else {
        return Ok(None);
    };
    let parsed_opt = fulltext::parse_query(text)?;
    let mut boosts = Vec::with_capacity(fields.len());
    for field in fields {
        let boost_val = field.boost.eval(&[], &runtime.context)?;
        if matches!(boost_val, Value::Null) {
            return Ok(None);
        }
        let Some(boost) = crate::types::Number::of(&boost_val).map(|n| n.to_f64()) else {
            return Err(QueryError::TypeError(
                "every boost weight in `multi_match` must be a number".to_owned(),
            )
            .into());
        };
        if !boost.is_finite() || boost <= 0.0 || boost > 1000.0 {
            return Err(QueryError::TypeError(
                "field boost weights must be finite and in (0, 1000]".to_owned(),
            )
            .into());
        }
        boosts.push(boost);
    }
    let Some(parsed) = parsed_opt else {
        return Ok(Some(FullTextRows::default()));
    };
    let mut combined: HashMap<Vec<u8>, f64> = HashMap::new();
    let mut read = 0usize;
    for (field, boost) in fields.iter().zip(boosts) {
        if !fulltext::has_natural_postings(runtime.engine, codec, &field.index)? {
            if !has_rows(runtime, codec)? {
                return Ok(Some(FullTextRows::default()));
            }
            return Ok(None);
        }
        let Some(corpus) =
            fulltext::corpus_of_slot(runtime.engine, codec, &field.index, field.field_ordinal)?
        else {
            continue;
        };
        match eval_fulltext_index_node(
            runtime,
            codec,
            &field.index,
            field.field_ordinal,
            corpus,
            &parsed,
            &mut read,
        )? {
            IndexEval::NeedFullScan => return Ok(None),
            IndexEval::Exact(scores) => {
                for (primary, score) in scores {
                    combined
                        .entry(primary)
                        .and_modify(|prev| *prev += score * boost)
                        .or_insert(score * boost);
                }
            }
            IndexEval::CandidateSuperset(candidates) => {
                let verified = verify_fulltext_superset(
                    runtime,
                    codec,
                    &field.index,
                    field.field_ordinal,
                    candidates,
                    &parsed,
                )?;
                for (primary, score) in verified {
                    combined
                        .entry(primary)
                        .and_modify(|prev| *prev += score * boost)
                        .or_insert(score * boost);
                }
            }
        }
    }
    Ok(Some(order_fulltext_candidates(combined, rank, runtime)?))
}

enum CrossFieldEval {
    Exact(HashSet<Vec<u8>>),
    Superset(HashSet<Vec<u8>>),
    NeedFullScan,
}

struct IndexedFieldCorpus<'a> {
    index: &'a IndexSchema,
    field_ordinal: Option<u8>,
    corpus: fulltext::Corpus,
}

fn eval_cross_field_node(
    runtime: &Runtime<'_>,
    codec: &RowCodec,
    slots: &[IndexedFieldCorpus<'_>],
    node: &fulltext::QueryNode,
    read: &mut usize,
) -> SpydResult<CrossFieldEval> {
    runtime.budget.check_deadline()?;
    match node {
        fulltext::QueryNode::Not(_) => Ok(CrossFieldEval::NeedFullScan),
        fulltext::QueryNode::And(items) => {
            let mut positives = Vec::new();
            let mut negatives = Vec::new();
            for item in items {
                if let fulltext::QueryNode::Not(inner) = item {
                    negatives.push(inner.as_ref());
                } else {
                    positives.push(item);
                }
            }
            if positives.is_empty() {
                return Ok(CrossFieldEval::NeedFullScan);
            }
            let mut acc: Option<HashSet<Vec<u8>>> = None;
            let mut is_superset = false;
            for pos in positives {
                let (set, sup) = match eval_cross_field_node(runtime, codec, slots, pos, read)? {
                    CrossFieldEval::NeedFullScan => return Ok(CrossFieldEval::NeedFullScan),
                    CrossFieldEval::Exact(s) => (s, false),
                    CrossFieldEval::Superset(s) => (s, true),
                };
                is_superset |= sup;
                if set.is_empty() {
                    return Ok(CrossFieldEval::Exact(HashSet::new()));
                }
                acc = Some(match acc {
                    None => set,
                    Some(prev) => prev.intersection(&set).cloned().collect(),
                });
                if acc.as_ref().is_some_and(HashSet::is_empty) {
                    return Ok(CrossFieldEval::Exact(HashSet::new()));
                }
            }
            let mut acc = acc.unwrap_or_default();
            for neg in negatives {
                match eval_cross_field_node(runtime, codec, slots, neg, read)? {
                    CrossFieldEval::Exact(excluded) => {
                        for k in excluded {
                            acc.remove(&k);
                        }
                    }
                    CrossFieldEval::Superset(_) | CrossFieldEval::NeedFullScan => {
                        is_superset = true;
                    }
                }
            }
            if acc.is_empty() || !is_superset {
                Ok(CrossFieldEval::Exact(acc))
            } else {
                Ok(CrossFieldEval::Superset(acc))
            }
        }
        fulltext::QueryNode::Or(items) => {
            let mut out = HashSet::new();
            let mut is_superset = false;
            for item in items {
                match eval_cross_field_node(runtime, codec, slots, item, read)? {
                    CrossFieldEval::NeedFullScan => return Ok(CrossFieldEval::NeedFullScan),
                    CrossFieldEval::Exact(s) => out.extend(s),
                    CrossFieldEval::Superset(s) => {
                        is_superset = true;
                        out.extend(s);
                    }
                }
            }
            if out.is_empty() || !is_superset {
                Ok(CrossFieldEval::Exact(out))
            } else {
                Ok(CrossFieldEval::Superset(out))
            }
        }
        fulltext::QueryNode::Should {
            clauses,
            min_should_match,
        } => {
            let mut counts: HashMap<Vec<u8>, usize> = HashMap::new();
            let mut is_superset = false;
            for clause in clauses {
                if matches!(clause, fulltext::QueryNode::Not(_)) {
                    return Ok(CrossFieldEval::NeedFullScan);
                }
                let (set, sup) = match eval_cross_field_node(runtime, codec, slots, clause, read)? {
                    CrossFieldEval::NeedFullScan => return Ok(CrossFieldEval::NeedFullScan),
                    CrossFieldEval::Exact(s) => (s, false),
                    CrossFieldEval::Superset(s) => (s, true),
                };
                is_superset |= sup;
                for k in set {
                    *counts.entry(k).or_insert(0) += 1;
                }
            }
            let out: HashSet<Vec<u8>> = counts
                .into_iter()
                .filter_map(|(k, hits)| (hits >= *min_should_match).then_some(k))
                .collect();
            if out.is_empty() || !is_superset {
                Ok(CrossFieldEval::Exact(out))
            } else {
                Ok(CrossFieldEval::Superset(out))
            }
        }
        leaf => {
            let mut out = HashSet::new();
            let mut is_superset = false;
            for slot in slots {
                match eval_fulltext_index_node(
                    runtime,
                    codec,
                    slot.index,
                    slot.field_ordinal,
                    slot.corpus,
                    leaf,
                    read,
                )? {
                    IndexEval::NeedFullScan => return Ok(CrossFieldEval::NeedFullScan),
                    IndexEval::Exact(map) => out.extend(map.into_keys()),
                    IndexEval::CandidateSuperset(map) => {
                        is_superset = true;
                        out.extend(map.into_keys());
                    }
                }
            }
            if out.is_empty() || !is_superset {
                Ok(CrossFieldEval::Exact(out))
            } else {
                Ok(CrossFieldEval::Superset(out))
            }
        }
    }
}

/// Evaluate `node` across multiple indexed full-text slots of one collection,
/// returning either exact/superset candidate primary keys or `None` if a sequential scan is needed.
pub(crate) fn eval_cross_field_index_candidates(
    runtime: &Runtime<'_>,
    codec: &RowCodec,
    slot_refs: &[(&IndexSchema, Option<u8>)],
    node: &fulltext::QueryNode,
) -> SpydResult<Option<Vec<Vec<u8>>>> {
    let mut slots = Vec::with_capacity(slot_refs.len());
    for &(index, field_ordinal) in slot_refs {
        if !fulltext::has_natural_postings(runtime.engine, codec, index)? {
            if !has_rows(runtime, codec)? {
                return Ok(Some(Vec::new()));
            }
            return Ok(None);
        }
        if let Some(corpus) = fulltext::corpus_of_slot(runtime.engine, codec, index, field_ordinal)?
        {
            slots.push(IndexedFieldCorpus {
                index,
                field_ordinal,
                corpus,
            });
        }
    }
    if slots.is_empty() {
        return Ok(Some(Vec::new()));
    }
    let mut read = 0usize;
    match eval_cross_field_node(runtime, codec, &slots, node, &mut read)? {
        CrossFieldEval::NeedFullScan => Ok(None),
        CrossFieldEval::Exact(set) | CrossFieldEval::Superset(set) => {
            let mut pks: Vec<Vec<u8>> = set.into_iter().collect();
            pks.sort_unstable();
            Ok(Some(pks))
        }
    }
}

/// The query vector and the number of rows that `nearest` asks for.
fn vector_query(
    runtime: &Runtime<'_>,
    query: &Expr,
    k: &Expr,
    dimensions: u32,
    name: &str,
) -> SpydResult<(Vec<f32>, usize)> {
    let value = query.eval(&[], &runtime.context)?;
    let vector = match &value {
        Value::Vector(values) => values.to_vec(),
        Value::Json(serde_json::Value::Array(items)) => items
            .iter()
            .map(|item| item.as_f64().map(|value| value as f32))
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| {
                spyd_core::error::QueryError::TypeError(
                    "every value of the query vector is a number".to_owned(),
                )
            })?,
        _ => {
            return Err(spyd_core::error::QueryError::TypeError(
                "the query of `nearest` is a vector".to_owned(),
            )
            .into());
        }
    };
    if vector.len() != dimensions as usize {
        return Err(spyd_core::error::QueryError::TypeError(format!(
            "the query vector has {} dimensions, and `{name}` holds vector({dimensions})",
            vector.len()
        ))
        .into());
    }
    let k = match k.eval(&[], &runtime.context)? {
        Value::U64(value) => value as usize,
        Value::I64(value) if value >= 0 => value as usize,
        _ => {
            return Err(spyd_core::error::QueryError::TypeError(
                "the third argument of `nearest` is a whole number".to_owned(),
            )
            .into());
        }
    };
    if k == 0 || k > crate::vector_index::MAX_K {
        return Err(spyd_core::error::QueryError::TypeError(format!(
            "`nearest` takes between 1 and {} rows, and this is {k}",
            crate::vector_index::MAX_K
        ))
        .into());
    }
    Ok((vector, k))
}

/// The rows of the graph or of the exact entries of `index`.
#[allow(clippy::too_many_arguments)]
fn geo_rows(
    _scan: &Scan,
    runtime: &Runtime<'_>,
    codec: &RowCodec,
    index: &IndexSchema,
    _field: usize,
    query: &crate::plan::GeoQuery,
) -> SpydResult<FullTextRows> {
    let number = |expr: &Expr| -> SpydResult<f64> {
        match expr.eval(&[], &runtime.context)? {
            Value::F64(value) => Ok(value),
            Value::F32(value) => Ok(f64::from(value)),
            Value::I64(value) => Ok(value as f64),
            Value::U64(value) => Ok(value as f64),
            Value::Decimal { mantissa, scale } => {
                Ok(mantissa as f64 / 10f64.powi(i32::from(scale)))
            }
            _ => Err(spyd_core::error::QueryError::TypeError(
                "a geo coordinate or distance is a number".to_owned(),
            )
            .into()),
        }
    };
    let rows: Vec<Vec<u8>> = match query {
        crate::plan::GeoQuery::Contains { lat, lng } => {
            let point = crate::geo::Point::new(number(lat)?, number(lng)?).ok_or_else(|| {
                spyd_core::error::QueryError::TypeError(
                    "the point of `geo_contains` is on the globe".to_owned(),
                )
            })?;
            crate::geo::contains_rows(runtime.engine, codec, index, point, runtime.budget)?
        }
        crate::plan::GeoQuery::Within {
            lat_min,
            lng_min,
            lat_max,
            lng_max,
        } => {
            let bounds = crate::geo::Bounds::new(
                number(lat_min)?,
                number(lng_min)?,
                number(lat_max)?,
                number(lng_max)?,
            )
            .ok_or_else(|| {
                spyd_core::error::QueryError::TypeError(
                    "the bounds of `geo_within` are on the globe".to_owned(),
                )
            })?;
            crate::geo::bbox_rows(runtime.engine, codec, index, bounds, runtime.budget)?
                .into_iter()
                .map(|(key, _)| key)
                .collect()
        }
        crate::plan::GeoQuery::Radius { lat, lng, metres } => {
            let centre = crate::geo::Point::new(number(lat)?, number(lng)?).ok_or_else(|| {
                spyd_core::error::QueryError::TypeError(
                    "the centre of `geo_radius` is on the globe".to_owned(),
                )
            })?;
            crate::geo::radius_rows(
                runtime.engine,
                codec,
                index,
                centre,
                number(metres)?,
                runtime.budget,
            )?
            .into_iter()
            .map(|(key, _)| key)
            .collect()
        }
        crate::plan::GeoQuery::Near { lat, lng, k } => {
            let centre = crate::geo::Point::new(number(lat)?, number(lng)?).ok_or_else(|| {
                spyd_core::error::QueryError::TypeError(
                    "the centre of `geo_near` is on the globe".to_owned(),
                )
            })?;
            let k = match k.eval(&[], &runtime.context)? {
                Value::U64(value) => value as usize,
                Value::I64(value) if value >= 0 => value as usize,
                _ => {
                    return Err(spyd_core::error::QueryError::TypeError(
                        "the fourth argument of `geo_near` is a whole number".to_owned(),
                    )
                    .into());
                }
            };
            let expected = crate::geo::meta_of(runtime.engine, codec, index)?;
            crate::geo::near_rows(
                runtime.engine,
                codec,
                index,
                centre,
                k,
                expected,
                runtime.budget,
            )?
            .into_iter()
            .map(|(key, _)| key)
            .collect()
        }
    };
    let held = rows.iter().map(|key| key.len() + 16).sum::<usize>();
    runtime.budget.take(held)?;
    Ok(FullTextRows {
        keys: rows.into(),
        held,
        keys_are_primary: true,
    })
}

#[allow(clippy::too_many_arguments)]
fn vector_rows(
    scan: &Scan,
    runtime: &Runtime<'_>,
    codec: &RowCodec,
    index: &IndexSchema,
    field: usize,
    query: &Expr,
    k: &Expr,
    metric: crate::vector_index::VectorMetric,
) -> SpydResult<FullTextRows> {
    let dimensions = crate::vector_index::expected_dimensions(codec, index)?;
    let (vector, k) = vector_query(runtime, query, k, dimensions, &scan.columns[field].name)?;
    let rows = crate::vector_index::nearest(
        runtime.engine,
        codec,
        index,
        &vector,
        k,
        metric,
        runtime.budget,
    )?;
    let held = rows.iter().map(|(_, key)| key.len() + 16).sum::<usize>();
    Ok(FullTextRows {
        keys: rows.into_iter().map(|(_, key)| key).collect(),
        held,
        keys_are_primary: true,
    })
}

/// The rows that a `nearest` query may see when a row policy or a mask
/// forbids reading the graph.
///
/// The scan reads every row, applies the security predicate first and the
/// masks second, exactly as a scan without an index does, and measures the
/// distance of the vector that the session may see. A row that the policy
/// hides is never measured, so the order of the answer cannot tell a hidden
/// row apart; a row whose vector a mask replaces is measured with the masked
/// value. The graph is not read at all, so the time and the number of reads
/// of the query do not depend on which rows are hidden.
#[allow(clippy::too_many_arguments)]
fn secure_vector_rows(
    scan: &Scan,
    runtime: &Runtime<'_>,
    codec: &RowCodec,
    field: usize,
    query: &Expr,
    k: &Expr,
    metric: crate::vector_index::VectorMetric,
) -> SpydResult<FullTextRows> {
    let crate::types::Type::Data(DataType::Vector { dimensions }) = &scan.columns[field].ty else {
        return Err(SpydError::Corruption(
            "a nearest-neighbor scan reads a column that holds no vectors".to_owned(),
        ));
    };
    let dimensions = *dimensions;
    let (vector, k) = vector_query(runtime, query, k, dimensions, &scan.columns[field].name)?;
    let prefix = codec.row_prefix();
    let end = prefix_end(&prefix);
    let mut next = Some(prefix);
    let mut rows: Vec<(f64, Vec<u8>, Vec<u8>)> = Vec::new();
    let mut read = 0usize;
    let mut held = 0usize;
    while let Some(start) = next {
        runtime.budget.check_deadline()?;
        let batch = runtime
            .engine
            .scan_batch(&start, end.as_deref(), SCAN_BATCH)?;
        next = batch.resume;
        for (key, value) in &batch.entries {
            read = read.saturating_add(1);
            if read > crate::vector_index::MAX_CANDIDATES {
                return Err(spyd_core::error::QueryError::ResourceBudgetExceeded(
                    "the collection is larger than one secure nearest-neighbor query may scan"
                        .to_owned(),
                )
                .into());
            }
            let mut row = codec.decode_stored(runtime.engine, key, value, None)?;
            if let Some(filter) = &scan.security_filter
                && !filter.holds(&row, &runtime.context)?
            {
                continue;
            }
            for (position, mask) in &scan.masks {
                row[*position] = mask.eval(&row, &runtime.context)?;
            }
            let stored = match &row[field] {
                Value::Vector(values) => values,
                Value::Null => continue,
                other => {
                    return Err(spyd_core::error::QueryError::TypeError(format!(
                        "`{}` holds {}, which is not a vector",
                        scan.columns[field].name,
                        crate::types::value_type(other)
                    ))
                    .into());
                }
            };
            if stored.len() != dimensions as usize {
                return Err(SpydError::Corruption(format!(
                    "an entry of the vector index `{}` has the wrong dimensions",
                    scan.collection.name
                )));
            }
            let mut primary = Vec::new();
            codec.encode_primary(&mut primary, &row)?;
            let distance = metric.distance(&vector, stored);
            let cost = row_size(&row) + primary.len() + 16;
            runtime.budget.take(cost)?;
            held = held.saturating_add(cost);
            rows.push((distance, primary, key.clone()));
        }
    }
    rows.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    rows.truncate(k);
    Ok(FullTextRows {
        keys: rows.into_iter().map(|(_, _, key)| key).collect(),
        held,
        keys_are_primary: false,
    })
}

/// Whether the collection that `codec` addresses holds a row that the
/// statement can see.
fn has_rows(runtime: &Runtime<'_>, codec: &RowCodec) -> SpydResult<bool> {
    let prefix = codec.row_prefix();
    let end = prefix_end(&prefix);
    Ok(!runtime
        .engine
        .scan_batch(&prefix, end.as_deref(), 1)?
        .entries
        .is_empty())
}

impl<'a> ScanOperator<'a> {
    fn open(scan: &'a Scan, runtime: &'a Runtime<'a>) -> SpydResult<ScanOperator<'a>> {
        Self::open_narrowed(scan, runtime, None)
    }

    /// Open a scan, or the part of it that lies inside `narrowed`.
    ///
    /// A worker of a parallel index scan is handed a range of the index entry
    /// keyspace and reads only that range. The range is intersected with the
    /// access path's own bounds, so a worker can never read an entry the
    /// sequential scan would not read, and the ordered and reversed logic is
    /// unchanged: a narrowed range is still a contiguous range of the same
    /// index.
    fn open_narrowed(
        scan: &'a Scan,
        runtime: &'a Runtime<'a>,
        narrowed: Option<&(Vec<u8>, Option<Vec<u8>>)>,
    ) -> SpydResult<ScanOperator<'a>> {
        Self::open_with_cache(scan, runtime, narrowed, None, None)
    }

    fn open_primary_keys(
        scan: &'a Scan,
        runtime: &'a Runtime<'a>,
        primary_keys: Vec<Vec<u8>>,
    ) -> SpydResult<ScanOperator<'a>> {
        Self::open_with_cache(scan, runtime, None, None, Some(primary_keys))
    }

    /// [`open_narrowed`], reusing a decoded-column cache.
    ///
    /// A worker of a parallel index scan shares that cache with its sibling
    /// workers: it holds decoded columns, and a segment is immutable, so the
    /// values are the same for every worker and decoding them once instead of
    /// `workers` times is the difference between a range scan that speeds up
    /// and one that slows down as parallelism rises.
    fn open_with_cache(
        scan: &'a Scan,
        runtime: &'a Runtime<'a>,
        narrowed: Option<&(Vec<u8>, Option<Vec<u8>>)>,
        shared_cache: Option<ProbeColumns>,
        override_primary_keys: Option<Vec<Vec<u8>>>,
    ) -> SpydResult<ScanOperator<'a>> {
        if let Some(hint) = &scan.hint_index {
            let chosen = match &scan.access {
                Access::Index { index, .. } => Some(index.name.as_str()),
                _ => None,
            };
            if chosen != Some(hint.as_str()) {
                return Err(spyd_core::error::QueryError::TypeError(format!(
                    "the statement requires index `{hint}`, but the planner chose {}",
                    chosen.map_or("a scan".to_owned(), |name| format!("index `{name}`"))
                ))
                .into());
            }
        }
        let codec = RowCodec::new(Arc::clone(&scan.collection))
            .with_keyring(runtime.keyring.clone())
            .with_tenant(runtime.tenant);
        let mut fulltext = None;
        let (index, bounds) = if let Some(primary_keys) = override_primary_keys {
            let held: usize = primary_keys.iter().map(|k| k.len()).sum();
            runtime.budget.take(held)?;
            fulltext = Some(FullTextRows {
                keys: primary_keys.into(),
                held,
                keys_are_primary: true,
            });
            (None, None)
        } else {
            match &scan.access {
                Access::Full => {
                    let prefix = codec.row_prefix();
                    let end = prefix_end(&prefix);
                    (None, Some((prefix, end)))
                }
                Access::Primary(range) => {
                    let fields: Vec<(u16, DataType)> = codec
                        .key
                        .iter()
                        .map(|&position| {
                            (codec.fields[position].0, codec.fields[position].1.clone())
                        })
                        .collect();
                    if codec.is_partitioned() {
                        // A row is stored under its partition, so a range of the
                        // primary key reaches one partition only when it fixes
                        // the partition field. A partition that it does not name
                        // is never guessed: the scan reads every partition and
                        // the condition of the scan rejects what lies outside the
                        // range.
                        match partition_bounds(&codec, &fields, range, runtime)? {
                            Some((prefix, fixed)) => {
                                let mut range = range.clone();
                                range.equal.drain(..fixed);
                                (
                                    None,
                                    key_bounds(
                                        prefix,
                                        &fields[fixed..],
                                        &range,
                                        runtime,
                                        false,
                                        0,
                                        &[],
                                    )?,
                                )
                            }
                            None => {
                                let prefix = codec.row_prefix_all();
                                let end = prefix_end(&prefix);
                                (None, Some((prefix, end)))
                            }
                        }
                    } else {
                        (
                            None,
                            key_bounds(codec.row_prefix(), &fields, range, runtime, false, 0, &[])?,
                        )
                    }
                }
                Access::Geo {
                    index,
                    field,
                    query,
                } => {
                    if let Some(index) = index.clone() {
                        fulltext = Some(geo_rows(scan, runtime, &codec, &index, *field, query)?);
                        (None, None)
                    } else {
                        let prefix = codec.row_prefix();
                        let end = prefix_end(&prefix);
                        (None, Some((prefix, end)))
                    }
                }
                Access::Intersect { accesses } => {
                    let mut candidates: Option<HashSet<Vec<u8>>> = None;
                    for access in accesses {
                        let keys = match access {
                            Access::FullText {
                                index,
                                field_ordinal,
                                query,
                                extra,
                                kind,
                                rank,
                            } => fulltext_rows(
                                scan,
                                runtime,
                                &codec,
                                index,
                                *field_ordinal,
                                query,
                                extra.as_ref(),
                                *kind,
                                *rank,
                            )?
                            .ok_or_else(|| {
                                spyd_core::error::QueryError::TypeError(
                                    "the full-text index cannot take part in this intersection"
                                        .to_owned(),
                                )
                            })?
                            .keys
                            .into_iter()
                            .collect::<Vec<_>>(),
                            Access::MultiFullText {
                                fields,
                                query,
                                rank,
                            } => multi_fulltext_rows(scan, runtime, &codec, fields, query, *rank)?
                                .ok_or_else(|| {
                                    spyd_core::error::QueryError::TypeError(
                                        "the full-text index cannot take part in this intersection"
                                            .to_owned(),
                                    )
                                })?
                                .keys
                                .into_iter()
                                .collect::<Vec<_>>(),
                            Access::Vector {
                                index,
                                field,
                                query,
                                k,
                                metric,
                            } => {
                                let index = index.as_ref().ok_or_else(|| {
                                    spyd_core::error::QueryError::TypeError(
                                        "the vector index cannot take part in this intersection"
                                            .to_owned(),
                                    )
                                })?;
                                vector_rows(
                                    scan, runtime, &codec, index, *field, query, k, *metric,
                                )?
                                .keys
                                .into_iter()
                                .collect()
                            }
                            Access::Geo {
                                index,
                                field,
                                query,
                            } => {
                                let index = index.as_ref().ok_or_else(|| {
                                    spyd_core::error::QueryError::TypeError(
                                        "the geo index cannot take part in this intersection"
                                            .to_owned(),
                                    )
                                })?;
                                geo_rows(scan, runtime, &codec, index, *field, query)?
                                    .keys
                                    .into_iter()
                                    .collect()
                            }
                            _ => Vec::new(),
                        };
                        let set: HashSet<Vec<u8>> = keys.into_iter().collect();
                        candidates = Some(match candidates {
                            None => set,
                            Some(current) => current.intersection(&set).cloned().collect(),
                        });
                    }
                    let mut keys: Vec<Vec<u8>> =
                        candidates.unwrap_or_default().into_iter().collect();
                    keys.sort_unstable();
                    let held = keys.iter().map(|key| key.len() + 16).sum::<usize>();
                    runtime.budget.take(held)?;
                    fulltext = Some(FullTextRows {
                        keys: keys.into(),
                        held,
                        keys_are_primary: true,
                    });
                    (None, None)
                }
                Access::Vector {
                    index,
                    field,
                    query,
                    k,
                    metric,
                } => {
                    fulltext = Some(match index {
                        Some(index) => {
                            vector_rows(scan, runtime, &codec, index, *field, query, k, *metric)?
                        }
                        // A row policy or a mask makes the scan read every row
                        // and measure the vector that the session may see. The
                        // graph is not read, so a hidden row cannot influence the
                        // answer or the work that the query does.
                        None => {
                            secure_vector_rows(scan, runtime, &codec, *field, query, k, *metric)?
                        }
                    });
                    (None, None)
                }
                Access::FullText {
                    index,
                    field_ordinal,
                    query,
                    extra,
                    kind,
                    rank,
                } => {
                    fulltext = fulltext_rows(
                        scan,
                        runtime,
                        &codec,
                        index,
                        *field_ordinal,
                        query,
                        extra.as_ref(),
                        *kind,
                        *rank,
                    )?;
                    if fulltext.is_some() {
                        (None, None)
                    } else {
                        let prefix = codec.row_prefix();
                        let end = prefix_end(&prefix);
                        (None, Some((prefix, end)))
                    }
                }
                Access::MultiFullText {
                    fields,
                    query,
                    rank,
                } => {
                    fulltext = multi_fulltext_rows(scan, runtime, &codec, fields, query, *rank)?;
                    if fulltext.is_some() {
                        (None, None)
                    } else {
                        let prefix = codec.row_prefix();
                        let end = prefix_end(&prefix);
                        (None, Some((prefix, end)))
                    }
                }
                Access::Ordered { index, range, .. } => {
                    // The ordered scan reads the index in its own order, so its
                    // bounds are the same range an ordinary index scan would use;
                    // what differs is when it stops, which `next` decides.
                    let fields: Vec<(u16, DataType)> = index
                        .fields
                        .iter()
                        .map(|id| (*id, codec.fields[codec.position(*id)].1.clone()))
                        .collect();
                    let prefix = codec.index_prefix_of(index.id);
                    (
                        Some(index),
                        key_bounds(
                            prefix,
                            &fields,
                            range,
                            runtime,
                            index.kind == crate::catalog::IndexKind::Blind,
                            scan.collection.id,
                            &index.directions,
                        )?,
                    )
                }
                Access::Index { index, range } => {
                    let fields: Vec<(u16, DataType)> = index
                        .fields
                        .iter()
                        .map(|id| (*id, codec.fields[codec.position(*id)].1.clone()))
                        .collect();
                    let prefix = codec.index_prefix_of(index.id);
                    (
                        Some(index),
                        key_bounds(
                            prefix,
                            &fields,
                            range,
                            runtime,
                            index.kind == crate::catalog::IndexKind::Blind,
                            scan.collection.id,
                            &index.directions,
                        )?,
                    )
                }
            }
        };
        // A segment is the unit a column store decodes, so a scan of one is
        // cheapest when it reads whole segments and filters them. That is what
        // a full scan does, and a primary-key **range** is the same walk of the
        // same segments with both ends shortened, so it reads them the same
        // way: measured, a primary-key range of 1 000 rows cost 520 ms through
        // the per-row pointer path against 9 ms this way.
        //
        // An index range is deliberately not included: its rows are scattered
        // through the segments, so walking every segment would read the whole
        // collection to answer a question about a few thousand rows.
        let columnar = fulltext.is_none()
            && scan.collection.can_scan_segments()
            && matches!(scan.access, Access::Full | Access::Primary(_));
        let (next, end, segment_next, segment_end) = if columnar {
            let prefix = columnar::collection_prefix(codec.tenant(), scan.collection.id);
            let end = prefix_end(&prefix);
            (None, None, Some(prefix), end)
        } else {
            let (next, end) = match bounds {
                Some((start, end)) => (Some(start), end),
                None => (None, None),
            };
            // A narrowed scan starts no earlier than its range and stops no
            // later than it, on top of whatever bounds the access path has.
            let (next, end) = match narrowed {
                None => (next, end),
                Some((start, limit)) => (
                    Some(match &next {
                        Some(own) if own > start => own.clone(),
                        _ => start.clone(),
                    }),
                    match (end, limit) {
                        (Some(own), Some(limit)) => {
                            Some(if &own < limit { own } else { limit.clone() })
                        }
                        (Some(own), None) => Some(own),
                        (None, Some(limit)) => Some(limit.clone()),
                        (None, None) => None,
                    },
                ),
            };
            (next, end, None, None)
        };
        // Which columns a decoded row has to carry. A full scan decodes only
        // the fields the plan reads. An index scan decodes the fields it reads
        // *and* the fields that verify its entry — the index's own fields and
        // the primary key — because `row_of_entry` recomputes the entry from
        // the row to reject a stale one. Decoding the rest is pure cost: on a
        // segment store an index probe decompresses one column body per field
        // it keeps, so the mask is most of the probe's price.
        let mut needed = scan.needed.clone();
        for position in &codec.key {
            needed[*position] = true;
        }
        if let Some(index) = index {
            for id in &index.fields {
                let position = codec.position(*id);
                if let Some(slot) = needed.get_mut(position) {
                    *slot = true;
                }
            }
        }
        let decode_needed =
            if columnar || scan.needed.iter().any(|needed| !needed) || index.is_some() {
                Some(needed)
            } else {
                None
            };
        let mut masked = vec![false; scan.columns.len()];
        for (position, _) in &scan.masks {
            if let Some(masked) = masked.get_mut(*position) {
                *masked = true;
            }
        }
        let predicate = if runtime.columnar_vectorized
            && scan.security_filter.is_none()
            && scan.audit_rules.is_empty()
        {
            scan.filter
                .as_ref()
                .and_then(|filter| crate::vector::compile(filter, &masked, &runtime.context))
        } else {
            None
        };
        let ordered = match &scan.access {
            Access::Ordered { wanted, .. } => {
                let wanted = count_of(wanted, runtime, "take")?;
                Some(OrderedStop {
                    wanted,
                    accepted: 0,
                })
            }
            _ => None,
        };
        // The visibility a columnar scan would otherwise prove per row, decided
        // once instead: a collection with no mutation at all needs no proof, and
        // a segment the mutation stamp does not name is the rows it was written
        // as.
        let append_only = if columnar {
            columnar_is_append_only(&codec, runtime.engine)?
        } else {
            false
        };
        let touched = if columnar && !append_only && scan.filter.is_none() {
            crate::columnar::MutationStamp::read(
                runtime.engine,
                runtime.tenant,
                scan.collection.id,
            )?
        } else {
            None
        };
        Ok(ScanOperator {
            runtime,
            scan,
            codec,
            index,
            append_only,
            touched,
            decode_needed,
            next,
            end,
            buffered: VecDeque::new(),
            columnar,
            segment_next,
            segment_end,
            segment_rows: VecDeque::new(),
            predicate,
            filter_program: scan.filter.as_ref().and_then(crate::compile::compile),
            audit: policy_audit_rules(scan, runtime)?,
            fulltext,
            ordered,
            resolved: VecDeque::new(),
            segment_cache: std::cell::RefCell::new(std::collections::BTreeMap::new()),
            column_cache: shared_cache.unwrap_or_else(|| {
                Arc::new(std::sync::Mutex::new(std::collections::BTreeMap::new()))
            }),
        })
    }

    fn fill(&mut self) -> SpydResult<bool> {
        while self.buffered.is_empty() {
            let Some(start) = self.next.take() else {
                return Ok(false);
            };
            if self.index.is_some() {
                // An index entry's value is the key of the row it names, so the
                // batch is read **with** its values: the probed rows would
                // otherwise have to derive that key again.
                let batch =
                    self.runtime
                        .engine
                        .scan_batch(&start, self.end.as_deref(), SCAN_BATCH)?;
                FILL_BATCHES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                FILL_ENTRIES.fetch_add(
                    batch.entries.len() as u64,
                    std::sync::atomic::Ordering::Relaxed,
                );
                self.next = batch.resume;
                self.buffered.extend(batch.entries);
                continue;
            }
            let batch = self
                .runtime
                .engine
                .scan_batch(&start, self.end.as_deref(), SCAN_BATCH)?;
            self.next = batch.resume;
            self.buffered.extend(batch.entries);
        }
        Ok(true)
    }

    /// Read one batch of segments and turn their visible rows into a row
    /// queue. A row is visible only when the current pointer value still
    /// names its segment position: that check supplies deletes, updates, and
    /// historical snapshots without rewriting an immutable segment.
    fn fill_columnar(&mut self) -> SpydResult<bool> {
        while self.segment_rows.is_empty() {
            let Some(start) = self.segment_next.take() else {
                return Ok(false);
            };
            let batch = self.runtime.engine.scan_keys_batch(
                &start,
                self.segment_end.as_deref(),
                SEGMENT_BATCH,
            )?;
            self.segment_next = batch.resume;
            let layout = self.codec.columnar_layout();
            for key in batch.keys {
                let segment = columnar::segment_number(&key)?;
                if let Some(filter) = &self.scan.filter
                    && self.runtime.columnar_zone_maps
                    && self.scan.security_filter.is_none()
                    && self.scan.audit_rules.is_empty()
                {
                    let stats_key =
                        columnar::stats_key(self.codec.tenant(), self.scan.collection.id, segment);
                    if let Some(stats) = self.runtime.engine.get(&stats_key)? {
                        match columnar::decode_stats(&layout, &stats) {
                            Ok(stats) => {
                                let mut masked = vec![false; layout.fields.len()];
                                for (position, _) in &self.scan.masks {
                                    if let Some(masked) = masked.get_mut(*position) {
                                        *masked = true;
                                    }
                                }
                                if crate::zonemap::can_skip(
                                    filter,
                                    &stats,
                                    layout.fields,
                                    &masked,
                                    &self.runtime.context,
                                )? {
                                    continue;
                                }
                            }
                            Err(error) => {
                                log::warn!(
                                    "ignoring damaged segment statistics for segment {segment}: {error}"
                                );
                            }
                        }
                    }
                }
                let Some(value) = self.runtime.engine.get(&key)? else {
                    continue;
                };
                let decoded = columnar::decode_batch_selected(
                    &layout,
                    &value,
                    self.decode_needed.as_deref(),
                )?;
                let truth = self
                    .predicate
                    .as_ref()
                    .map(|predicate| predicate.evaluate(&decoded));
                for ordinal in 0..decoded.row_count {
                    if truth.as_ref().is_some_and(|truth| truth.yes[ordinal] == 0) {
                        continue;
                    }
                    let row = decoded.row(ordinal);
                    // A row is live while its own key still points at its own
                    // ordinal, which costs one store lookup **per row**. Only a
                    // collection a write has touched can fail that test, and
                    // only in a segment the write named.
                    let live = self.append_only
                        || self
                            .touched
                            .as_ref()
                            .is_some_and(|stamp| !stamp.touches(segment));
                    let live = live || {
                        let pointer = columnar::encode_pointer(columnar::Pointer {
                            segment,
                            ordinal: ordinal as u32,
                        });
                        let row_key = self.codec.row_key(&row)?;
                        self.runtime.engine.get(&row_key)?.as_deref() == Some(pointer.as_slice())
                    };
                    if live && let Some(row) = self.accept(row, truth.is_some())? {
                        self.segment_rows.push_back(row);
                    }
                }
            }
        }
        Ok(true)
    }

    /// Apply the security predicate, masks, and, when the chunk predicate did
    /// not already do it, the user predicate. Then clear unneeded columns.
    fn accept(&self, row: Row, filter_done: bool) -> SpydResult<Option<Row>> {
        accept_row_with_program(
            self.scan,
            &self.runtime.context,
            &self.audit,
            self.filter_program.as_ref(),
            row,
            filter_done,
        )
    }

    /// Deliver one accepted row, honouring an ordered stop.
    ///
    /// A forward ordered scan returns the row and counts it; once it has
    /// accepted as many rows as the limit asks for, `finished` is true and the
    /// scan stops, which is what makes a top-k cost `k` index reads. A
    /// reversed ordered scan buffers the rows in index order and returns them
    /// in reverse when the index is exhausted, so its memory is bounded by the
    /// limit the planner proved.
    fn deliver(&mut self, row: Row) -> Option<Row> {
        let Some(stop) = self.ordered.as_mut() else {
            return Some(row);
        };
        stop.accepted += 1;
        Some(row)
    }

    /// Whether an ordered scan has accepted every row it was asked for.
    fn satisfied(&self) -> bool {
        self.ordered
            .as_ref()
            .is_some_and(|stop| stop.accepted >= stop.wanted)
    }

    /// Resolve a batch of index entries to their rows, in entry order.
    ///
    /// The pointers are read with **one** batched lookup rather than one per
    /// entry: `engine.get` fetches a page from the buffer pool for every key it
    /// reads, and an index scan asks for thousands. Measured on a range of
    /// 20 000 rows, the per-entry lookup was 16.5 ms of an 18 ms query.
    fn rows_of_entries(
        &self,
        index: &IndexSchema,
        entries: &[(Vec<u8>, Vec<u8>)],
    ) -> SpydResult<Vec<Option<Row>>> {
        // The value of an index entry is the pointer of the row it names, so
        // the row is decoded straight from it. Deriving the row key and then
        // reading the row's own entry for that pointer was a second page fetch
        // for every row a scan visited, measured at 922 ns and 16.5 ms of an
        // 18 ms range query.
        //
        // An entry written before the pointer was stored in it holds no value,
        // and is resolved the old way: the row key it names still leads to the
        // row. That is what makes the format change readable by a reader that
        // does not know which format a table was written in.
        let mut rows = Vec::with_capacity(entries.len());
        for (entry, stored) in entries {
            let row = match columnar::decode_pointer(stored) {
                Some(_) => {
                    // The same cached column reader the row key path uses:
                    // every column of a segment is decoded once and kept, so a
                    // probe is an array read rather than a segment decode.
                    self.decode_stored_at(stored)?
                }
                None => {
                    let key = self.codec.row_key_of_entry(index, entry)?;
                    let Some(value) = self.runtime.engine.get(&key)? else {
                        rows.push(None);
                        continue;
                    };
                    self.decode_probe(&key, &value)?
                }
            };
            // An entry that a concurrent write left behind must not add a row
            // to the answer: the row it names has to be the row whose entry
            // this is.
            if self.codec.index_key(index, &row)?.as_slice() != entry.as_slice() {
                rows.push(None);
                continue;
            }
            rows.push(Some(row));
        }
        Ok(rows)
    }

    /// Assemble a row from the columns of one segment.
    fn assemble(
        codec: &RowCodec,
        pointer: columnar::Pointer,
        wanted: &[u16],
        columns: Vec<Arc<Vec<Value>>>,
    ) -> SpydResult<Row> {
        let mut row = vec![Value::Null; codec.fields.len()];
        for (field, values) in wanted.iter().zip(columns) {
            let Some(value) = values.get(pointer.ordinal as usize) else {
                return Err(SpydError::Corruption(
                    "a columnar pointer names a row outside its segment".to_owned(),
                ));
            };
            let position = codec.position(*field);
            row[position] = value.clone();
        }
        Ok(row)
    }

    /// The fields a probe reads, in the order the cache answers them.
    fn wanted_fields(&self) -> Vec<u16> {
        (0..self.codec.fields.len())
            .filter(|field| {
                let needed = self
                    .decode_needed
                    .as_deref()
                    .is_none_or(|needed| needed.get(*field).copied().unwrap_or(true));
                needed || self.codec.key.contains(field)
            })
            .map(|field| self.codec.fields[field].0)
            .collect()
    }

    /// Decode the row a stored pointer names, through the column cache.
    fn decode_probe_pointer(&self, pointer: columnar::Pointer) -> SpydResult<Row> {
        let wanted = self.wanted_fields();
        let Some(columns) = self.decoded_columns(pointer.segment, &wanted)? else {
            // A row group or an encrypted column: the row decoder owns those
            // shapes, and it needs the row key, which the caller supplies.
            let segment = self.segment_of(pointer.segment)?;
            return columnar::decode_row_selected_verified(
                &self.codec.columnar_layout(),
                &segment,
                pointer.ordinal,
                self.decode_needed.as_deref(),
                true,
            );
        };
        Self::assemble(&self.codec, pointer, &wanted, columns)
    }

    /// Decode the row a stored pointer names, through the column cache.
    fn decode_stored_at(&self, stored: &[u8]) -> SpydResult<Row> {
        let Some(pointer) = columnar::decode_pointer(stored) else {
            return Err(SpydError::Corruption(
                "an index entry does not hold a pointer".to_owned(),
            ));
        };
        self.decode_probe_pointer(pointer)
    }

    /// Decode one row of an index probe, keeping the segment it read.
    ///
    /// An index probe resolves one row and reads its segment through a
    /// pointer. Consecutive probes usually name the same segment, so the bytes
    /// are retained and a later probe reads them without going to the store.
    fn decode_probe(&self, key: &[u8], value: &[u8]) -> SpydResult<Row> {
        let Some(pointer) = columnar::decode_pointer(value) else {
            return self.codec.decode_stored(
                self.runtime.engine,
                key,
                value,
                self.decode_needed.as_deref(),
            );
        };
        // Every field the plan needs, including the index's own fields and the
        // primary key, is read from its decoded column. The first probe in a
        // segment unpacks each column once; every probe after it is an array
        // read, which is what makes an index scan of a segment store cost the
        // entries it visits rather than the bodies it unpacks.
        // The columns of one segment are taken under **one** cache lookup, and
        // a column that is not there yet is decoded before the row is built:
        // the first probe into a segment pays for its columns and every later
        // probe is an array read. Locking once per field instead was three
        // locks per row, which measured 2.6 us a probe against 0.4 us of work.
        let wanted: Vec<u16> = (0..self.codec.fields.len())
            .filter(|field| {
                let needed = self
                    .decode_needed
                    .as_deref()
                    .is_none_or(|needed| needed.get(*field).copied().unwrap_or(true));
                needed || self.codec.key.contains(field)
            })
            .map(|field| self.codec.fields[field].0)
            .collect();
        let Some(columns) = self.decoded_columns(pointer.segment, &wanted)? else {
            // A row group or an encrypted column: fall back to the row decoder,
            // which owns those shapes.
            return self.decode_probe_slow(key, pointer);
        };
        let mut row = Self::assemble(&self.codec, pointer, &wanted, columns)?;
        if self.codec.row_key(&row)? != key {
            return Err(SpydError::Corruption(
                "a columnar pointer names a row with a different primary key".to_owned(),
            ));
        }
        if let Some(needed) = self.decode_needed.as_deref() {
            for (position, needed) in needed.iter().enumerate() {
                if !needed && !self.codec.key.contains(&position) {
                    row[position] = Value::Null;
                }
            }
        }
        Ok(row)
    }

    /// The row decoder, for a shape the column cache cannot serve.
    fn decode_probe_slow(&self, key: &[u8], pointer: columnar::Pointer) -> SpydResult<Row> {
        let segment = self.segment_of(pointer.segment)?;
        let mut row = columnar::decode_row_selected_verified(
            &self.codec.columnar_layout(),
            &segment,
            pointer.ordinal,
            self.decode_needed.as_deref(),
            true,
        )?;
        if self.codec.row_key(&row)? != key {
            return Err(SpydError::Corruption(
                "a columnar pointer names a row with a different primary key".to_owned(),
            ));
        }
        if let Some(needed) = self.decode_needed.as_deref() {
            for (position, needed) in needed.iter().enumerate() {
                if !needed && !self.codec.key.contains(&position) {
                    row[position] = Value::Null;
                }
            }
        }
        Ok(row)
    }

    /// The columns of one segment, under one cache lookup.
    ///
    /// The columns a row needs are all in the same segment, so they are read
    /// and decoded together: one lock for the row rather than one per field.
    /// Columns already decoded are cloned out of the cache, which is a
    /// reference count; the ones that are missing are decoded with the lock
    /// held only to insert them.
    fn decoded_columns(
        &self,
        segment: u64,
        fields: &[u16],
    ) -> SpydResult<Option<Vec<Arc<Vec<Value>>>>> {
        let mut found = Vec::with_capacity(fields.len());
        let mut missing = Vec::new();
        {
            let cache = self.column_cache.lock().expect("the column cache lock");
            for field in fields {
                match cache.get(&(segment, *field)) {
                    Some(values) => found.push(Some(Arc::clone(values))),
                    None => {
                        found.push(None);
                        missing.push(*field);
                    }
                }
            }
        }
        if !missing.is_empty() {
            let bytes = self.segment_of(segment)?;
            let layout = self.codec.columnar_layout();
            for field in &missing {
                let Some(decoded) = columnar::decode_column_for(&layout, &bytes, *field, true)?
                else {
                    return Ok(None);
                };
                let values = Arc::new(decoded.values);
                let mut cache = self.column_cache.lock().expect("the column cache lock");
                if cache.len() >= PROBE_COLUMNS
                    && let Some(oldest) = cache.keys().next().copied()
                {
                    cache.remove(&oldest);
                }
                cache.insert((segment, *field), Arc::clone(&values));
                let slot = fields
                    .iter()
                    .position(|wanted| wanted == field)
                    .expect("the field was asked for");
                found[slot] = Some(values);
            }
        }
        Ok(found.into_iter().collect())
    }

    /// The bytes of one segment, from the probe cache when it is there.
    ///
    /// An index probe that reads its segment through the store pays a copy of
    /// the whole segment out of the B-tree, which on a 9 KB segment is most of
    /// the probe. A scan of a bounded number of segments therefore keeps them
    /// resident: the working set of an index scan is small, because a
    /// collection of 200 000 rows in 2 000-row segments has 100 segments and
    /// the scan visits them repeatedly.
    fn segment_of(&self, segment: u64) -> SpydResult<Arc<Vec<u8>>> {
        if let Some(bytes) = self.segment_cache.borrow().get(&segment) {
            return Ok(Arc::clone(bytes));
        }
        let bytes = self
            .runtime
            .engine
            .get(&columnar::segment_key(
                self.codec.tenant(),
                self.codec.collection.id,
                segment,
            ))?
            .ok_or_else(|| {
                SpydError::Corruption(
                    "a columnar pointer names a segment that does not exist".to_owned(),
                )
            })?;
        // A segment enters the cache only after its checksum has been
        // checked, so every later read of it is known good.
        match columnar::segments_checksum(&bytes) {
            Some((actual, expected)) if actual == expected => {}
            Some(_) => {
                return Err(SpydError::Corruption(
                    "the columnar segment checksum does not match".to_owned(),
                ));
            }
            None => {
                return Err(SpydError::Corruption(
                    "a columnar segment has no valid header".to_owned(),
                ));
            }
        }
        let bytes = Arc::new(bytes);
        let mut cache = self.segment_cache.borrow_mut();
        // A bounded cache: the segments of a scan are a small working set, and
        // evicting the oldest keeps the memory of the scan bounded by
        // `PROBE_SEGMENTS`.
        if cache.len() >= PROBE_SEGMENTS
            && let Some(oldest) = cache.keys().next().copied()
        {
            cache.remove(&oldest);
        }
        cache.insert(segment, Arc::clone(&bytes));
        Ok(bytes)
    }
}

impl Operator for ScanOperator<'_> {
    fn next(&mut self) -> SpydResult<Option<Row>> {
        self.runtime.budget.check_deadline()?;
        // An ordered scan that has accepted every row its limit asked for is
        // done: nothing after those rows can change the answer, and reading
        // further is exactly the cost a top-k query is trying to avoid.
        if self.satisfied() {
            return Ok(None);
        }
        loop {
            if self.satisfied() {
                return Ok(None);
            }
            if self.fulltext.is_some() {
                let primary = self
                    .fulltext
                    .as_mut()
                    .and_then(|fulltext| fulltext.keys.pop_front());
                let Some(primary) = primary else {
                    if let Some(fulltext) = self.fulltext.take() {
                        self.runtime.budget.give_back(fulltext.held);
                    }
                    return Ok(None);
                };
                let key = if self
                    .fulltext
                    .as_ref()
                    .is_some_and(|fulltext| fulltext.keys_are_primary)
                {
                    self.codec.row_key_from_primary(&primary)?
                } else {
                    // The secure vector scan already holds the key of the
                    // row: a mask may have replaced a key column, and the
                    // primary bytes of the masked row need not name the row
                    // that the store holds.
                    primary
                };
                let Some(value) = self.runtime.engine.get(&key)? else {
                    continue;
                };
                let row = self.codec.decode_stored(
                    self.runtime.engine,
                    &key,
                    &value,
                    self.decode_needed.as_deref(),
                )?;
                if let Some(row) = self.accept(row, false)?.and_then(|row| self.deliver(row)) {
                    return Ok(Some(row));
                }
                continue;
            }
            if self.columnar {
                if let Some(row) = self.segment_rows.pop_front() {
                    if let Some(row) = self.deliver(row) {
                        return Ok(Some(row));
                    }
                    continue;
                }
                if !self.fill_columnar()? {
                    return Ok(None);
                }
                continue;
            }
            let row = match self.index {
                Some(index) => {
                    // The whole batch is resolved at once, so the pointers are
                    // read with one batched lookup rather than one per entry.
                    // An ordered scan resolves only the entries it may still
                    // return: reading past its stop would resolve rows it must
                    // never look at, and would also change which rows are
                    // marked in a right or full join.
                    let wanted = self
                        .ordered
                        .as_ref()
                        .map(|stop| stop.wanted.saturating_sub(stop.accepted))
                        .unwrap_or(usize::MAX);
                    while self.resolved.is_empty() {
                        if self.buffered.is_empty() && !self.fill()? {
                            return Ok(None);
                        }
                        let take = self.buffered.len().min(wanted);
                        let entries: Vec<(Vec<u8>, Vec<u8>)> =
                            self.buffered.iter().take(take).cloned().collect();
                        for _ in 0..take {
                            self.buffered.pop_front();
                        }
                        // Appended, never replaced: the queue holds the rows of
                        // the entries already taken from the input, and a
                        // batch that resolves to nothing must not discard them.
                        self.resolved.extend(self.rows_of_entries(index, &entries)?);
                    }
                    let Some(row) = self.resolved.pop_front() else {
                        return Ok(None);
                    };
                    let Some(row) = row else {
                        continue;
                    };
                    row
                }
                None => {
                    if !self.fill()? {
                        return Ok(None);
                    }
                    let (key, value) = self.buffered.pop_front().expect("filled");
                    self.codec.decode_stored(
                        self.runtime.engine,
                        &key,
                        &value,
                        self.decode_needed.as_deref(),
                    )?
                }
            };
            if let Some(row) = self.accept(row, false)?.and_then(|row| self.deliver(row)) {
                return Ok(Some(row));
            }
        }
    }

    fn next_batch(&mut self, limit: usize) -> SpydResult<Option<Vec<Row>>> {
        self.runtime.budget.check_deadline()?;
        if !self.columnar {
            let limit = limit.max(1);
            let mut rows = Vec::new();
            while rows.len() < limit {
                match self.next()? {
                    Some(row) => rows.push(row),
                    None => break,
                }
            }
            return Ok((!rows.is_empty()).then_some(rows));
        }
        while self.segment_rows.is_empty() {
            if !self.fill_columnar()? {
                return Ok(None);
            }
        }
        let limit = limit.max(1).min(self.segment_rows.len());
        let rows = self.segment_rows.drain(..limit).collect();
        Ok(Some(rows))
    }
}

/// A parallel scan of the rows that an index names.
///
/// An index scan resolves each of its entries to a row, and the entries are a
/// contiguous range of one index in key order. That makes the index scan
/// splittable exactly like a full scan: the entry range is cut into ordered,
/// disjoint sub-ranges and each worker reads one with its own scan operator.
/// The worker therefore understands the ordered and reversed cases unchanged —
/// it is still a forward or reverse walk of a contiguous range of an index.
///
/// The pieces a worker must not share are the probe caches (they are keyed by
/// segment and hold decoded rows, which is safe but useless to duplicate) and
/// the ordered stop counter, so every worker owns its own `ScanOperator`.
///
/// One thing is deliberately not parallel: a row policy, a mask, or an audit
/// rule holds a subquery engine that is not `Sync`. Such a scan stays
/// sequential, which is also why the plan resolver assumes an index scan is
/// row-local.
struct ParallelIndexScan<'a> {
    scan: &'a Scan,
    runtime: &'a Runtime<'a>,
    ranges: VecDeque<(Vec<u8>, Option<Vec<u8>>)>,
    buffered: VecDeque<Row>,
    workers: usize,
    /// The decoded columns every worker of this scan shares.
    ///
    /// A worker resolves its rows through its own `ScanOperator`, whose audit
    /// rules are resolved once per worker; they are the same rules, read from
    /// the same `Scan`, so nothing has to be handed across.
    cache: ProbeColumns,
}

impl<'a> ParallelIndexScan<'a> {
    /// Open the scan, or `None` when it must stay sequential.
    fn open(
        scan: &'a Scan,
        runtime: &'a Runtime<'a>,
        workers: usize,
    ) -> SpydResult<Option<ParallelIndexScan<'a>>> {
        if workers <= 1
            || !matches!(scan.access, Access::Index { .. })
            || scan.hint_index.is_some()
            || scan.materialized.is_some()
            || scan_reads_a_subquery(scan)
        {
            return Ok(None);
        }
        // A full-text, vector, geo, or ordered access is not an entry range of
        // one index and keeps its own path.
        let Access::Index { index, range } = &scan.access else {
            return Ok(None);
        };
        let codec = RowCodec::new(Arc::clone(&scan.collection))
            .with_keyring(runtime.keyring.clone())
            .with_tenant(runtime.tenant);
        let fields: Vec<(u16, DataType)> = index
            .fields
            .iter()
            .map(|id| (*id, codec.fields[codec.position(*id)].1.clone()))
            .collect();
        let prefix = codec.index_prefix_of(index.id);
        let Some((start, end)) = key_bounds(
            prefix,
            &fields,
            range,
            runtime,
            index.kind == crate::catalog::IndexKind::Blind,
            scan.collection.id,
            &index.directions,
        )?
        else {
            return Ok(None);
        };
        let ranges = split_scan(runtime.engine, start, end, workers)?;
        if ranges.len() <= 1 {
            return Ok(None);
        }
        Ok(Some(ParallelIndexScan {
            scan,
            runtime,
            ranges: ranges
                .into_iter()
                .map(|range| (range.start, range.end))
                .collect(),
            buffered: VecDeque::new(),
            workers,
            cache: Arc::new(std::sync::Mutex::new(std::collections::BTreeMap::new())),
        }))
    }

    /// Read one round of ranges, in parallel when a thread starts and on this
    /// thread when it cannot.
    fn run_round(&mut self) -> SpydResult<()> {
        let count = self.workers.min(self.ranges.len());
        if count == 0 {
            return Ok(());
        }
        let ranges: Vec<(Vec<u8>, Option<Vec<u8>>)> = self.ranges.drain(..count).collect();
        let mut results: Vec<Option<SpydResult<Vec<Row>>>> = (0..count).map(|_| None).collect();
        let mut on_this_thread = Vec::new();
        {
            let scan = self.scan;
            let worker = WorkerRuntime::of(self.runtime);
            std::thread::scope(|scope| {
                let mut handles = Vec::with_capacity(count);
                for (index, range) in ranges.into_iter().enumerate() {
                    let own = range.clone();
                    let worker = &worker;
                    let cache = &self.cache;
                    let spawned = std::thread::Builder::new()
                        .name(format!("spyd-index-{index}"))
                        .stack_size(2 * 1024 * 1024)
                        .spawn_scoped(scope, move || {
                            (
                                index,
                                read_index_range(scan, &worker.runtime(), cache, &own),
                            )
                        });
                    match spawned {
                        Ok(handle) => handles.push(handle),
                        Err(_) => on_this_thread.push((index, range)),
                    }
                }
                for handle in handles {
                    if let Ok((index, result)) = handle.join() {
                        results[index] = Some(result);
                    }
                }
            });
        }
        for (index, range) in on_this_thread {
            results[index] = Some(read_index_range(
                self.scan,
                self.runtime,
                &self.cache,
                &range,
            ));
        }
        for (index, result) in results.into_iter().enumerate() {
            let rows = result.unwrap_or_else(|| {
                Err(SpydError::Internal(format!(
                    "the worker {index} of an index scan stopped without a result"
                )))
            })?;
            self.buffered.extend(rows);
        }
        Ok(())
    }
}

/// Read one range of an index, resolving each entry to its row.
///
/// This is a whole `ScanOperator` narrowed to the range, so the probe caches,
/// the ordered stop, the zone maps, and the row work are exactly the sequential
/// ones. A narrowed scan reads only entries inside the range, and the ranges
/// are disjoint and ordered, so the concatenation is the sequential answer.
fn read_index_range(
    scan: &Scan,
    runtime: &Runtime<'_>,
    cache: &ProbeColumns,
    range: &(Vec<u8>, Option<Vec<u8>>),
) -> SpydResult<Vec<Row>> {
    let mut operator =
        ScanOperator::open_with_cache(scan, runtime, Some(range), Some(Arc::clone(cache)), None)?;
    let mut rows = Vec::new();
    while let Some(row) = operator.next()? {
        rows.push(row);
    }
    Ok(rows)
}

impl Operator for ParallelIndexScan<'_> {
    fn next(&mut self) -> SpydResult<Option<Row>> {
        self.runtime.budget.check_deadline()?;
        while self.buffered.is_empty() && !self.ranges.is_empty() {
            self.run_round()?;
        }
        Ok(self.buffered.pop_front())
    }

    fn next_batch(&mut self, limit: usize) -> SpydResult<Option<Vec<Row>>> {
        self.runtime.budget.check_deadline()?;
        while self.buffered.is_empty() && !self.ranges.is_empty() {
            self.run_round()?;
        }
        if self.buffered.is_empty() {
            return Ok(None);
        }
        let limit = limit.max(1).min(self.buffered.len());
        Ok(Some(self.buffered.drain(..limit).collect()))
    }
}

// --------------------------------------------------------- parallel scans

/// The decoded columns an index probe has kept, by segment and field.
///
/// Shared by the workers of a parallel index scan, because the thing it holds
/// is invariant: a segment is immutable, so the decoded column at
/// `(segment, field)` is the same for every reader. Giving each worker its own
/// cache made every worker decode the same columns again — 600 decodes became
/// 4 800 with eight workers — which is why the range scan got *slower* as
/// parallelism rose.
type ProbeColumns = Arc<std::sync::Mutex<std::collections::BTreeMap<(u64, u16), Arc<Vec<Value>>>>>;

/// How many segments an index probe keeps resident.
///
/// An index scan visits a small working set of segments repeatedly, so keeping
/// a few hundred of them turns the store read of each probe into a cache hit.
/// The bound keeps the memory a scan may hold predictable: 256 segments of a
/// collection whose segments are capped at 4 MiB is at most 1 GiB in the worst
/// case, and the segments of a typical analytical table are a few kilobytes.
const PROBE_SEGMENTS: usize = 256;

/// How many decoded probe rows a scan keeps.
///
/// A row of a wide collection is a few hundred bytes, so this bounds the
/// cache at a few megabytes and still covers every row an index scan revisits.
const PROBE_COLUMNS: usize = 512;

/// The most workers that one scan starts.
///
/// A scan starts one worker per range, and the ranges are read in rounds; a
/// host with more cores than this cap leaves the extra cores to concurrent
/// statements rather than to one scan. The ceiling exists because a scan of
/// resident pages stops scaling well before the core count of a large host:
/// the row store's page table, the versioned read path, and memory bandwidth
/// are shared.
pub const MAX_PARALLEL_WORKERS: usize = 16;

/// The rows that one worker produces in one batch. A batch is the unit of
/// memory that a worker holds and the unit of order that the merge preserves.
const PARALLEL_BATCH_ROWS: usize = 256;

/// A unit of the work of one scan: the key range that a worker reads.
///
/// A full scan splits its key space at the successor of a key, so the units
/// are disjoint and ordered, and a row that appears in two of them would be a
/// bug in the split rather than a duplicate to deduplicate.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ScanRange {
    start: Vec<u8>,
    end: Option<Vec<u8>>,
}

/// Split the key space `[start, end)` into ordered ranges of roughly equal
/// size.
///
/// The split must not confine its cuts to one end of the table. A sample that
/// reads only the first few thousand keys spans only the first page of a large
/// collection, so every cut lands there and one worker receives almost every
/// row. The sampling therefore **gallops**: it reads a batch of keys, skips a
/// growing number of batches, reads one key, and doubles the skip. The keys it
/// keeps are spread geometrically over the whole range using a logarithmic
/// number of reads, so the cuts land across the table whatever its size.
fn split_scan(
    engine: &dyn Store,
    start: Vec<u8>,
    end: Option<Vec<u8>>,
    target: usize,
) -> SpydResult<Vec<ScanRange>> {
    if target <= 1 {
        return Ok(vec![ScanRange { start, end }]);
    }
    /// The most batches one sampling pass reads, so splitting a huge
    /// collection stays cheap.
    const MAX_SAMPLE_READS: usize = 4_096;
    /// The most keys kept from one batch, so one batch cannot dominate the
    /// sample.
    const KEYS_PER_BATCH: usize = 8;

    let mut sample: Vec<Vec<u8>> = Vec::new();
    let mut cursor = Some(start.clone());
    let mut reads = 0usize;
    // The number of batches to skip before keeping the next key.
    let mut skip = 1usize;
    // Whether the next read is kept or skipped.
    let mut keep = true;
    while let Some(from) = cursor {
        if reads >= MAX_SAMPLE_READS {
            break;
        }
        reads += 1;
        let batch = engine.scan_keys_batch(&from, end.as_deref(), SCAN_BATCH)?;
        if batch.keys.is_empty() {
            break;
        }
        if keep {
            // Keep a few keys of the batch rather than only the first, so a
            // dense pass does not bias the sample to batch boundaries.
            let stride = (batch.keys.len() / KEYS_PER_BATCH).max(1);
            for key in batch.keys.iter().step_by(stride) {
                sample.push(key.clone());
            }
        }
        cursor = batch.resume;
        if cursor.is_none() {
            break;
        }
        // Skip `skip` reads, then keep one, then skip twice as many.
        skip = skip.saturating_mul(2);
        keep = true;
    }

    // The sample is spread over the whole range but is not uniform in key
    // space. Cut at the sample's own quantiles, which is what makes the ranges
    // comparable in size when the keys are spread logarithmically.
    if sample.len() < target {
        return Ok(vec![ScanRange { start, end }]);
    }
    let step = sample.len() / target;
    if step == 0 {
        return Ok(vec![ScanRange { start, end }]);
    }
    let mut boundaries: Vec<Vec<u8>> = Vec::with_capacity(target.saturating_sub(1));
    for index in 1..target {
        let boundary = successor(&sample[index * step - 1]);
        if boundaries
            .last()
            .is_none_or(|last: &Vec<u8>| last < &boundary)
        {
            boundaries.push(boundary);
        }
    }
    if boundaries.is_empty() {
        return Ok(vec![ScanRange { start, end }]);
    }
    let mut ranges = Vec::with_capacity(boundaries.len() + 1);
    let mut current = start;
    for boundary in boundaries {
        ranges.push(ScanRange {
            start: current.clone(),
            end: Some(boundary.clone()),
        });
        current = boundary;
    }
    ranges.push(ScanRange {
        start: current,
        end,
    });
    Ok(ranges)
}

/// Split a collection's segment keyspace into ordered ranges.
///
/// Segment keys are `prefix || u64`, so a collection's keys are dense and a
/// range of them is contiguous. A collection with fewer segments than ranges is
/// not split at all: starting a thread for one segment costs more than reading
/// it.
fn split_segment_keys(
    engine: &dyn Store,
    start: Vec<u8>,
    end: Option<Vec<u8>>,
    target: usize,
) -> SpydResult<Vec<ScanRange>> {
    if target <= 1 {
        return Ok(vec![ScanRange { start, end }]);
    }
    let mut keys: Vec<Vec<u8>> = Vec::new();
    let mut cursor = Some(start.clone());
    // Enough keys to place every boundary, and no more.
    while let Some(from) = cursor {
        if keys.len() >= target * 4 {
            break;
        }
        let batch = engine.scan_keys_batch(&from, end.as_deref(), SEGMENT_BATCH)?;
        if batch.keys.is_empty() {
            break;
        }
        keys.extend(batch.keys);
        cursor = batch.resume;
    }
    if keys.len() < target {
        return Ok(vec![ScanRange { start, end }]);
    }
    let step = keys.len() / target;
    if step == 0 {
        return Ok(vec![ScanRange { start, end }]);
    }
    let mut boundaries: Vec<Vec<u8>> = Vec::with_capacity(target.saturating_sub(1));
    for index in 1..target {
        let boundary = successor(&keys[index * step - 1]);
        if boundaries
            .last()
            .is_none_or(|last: &Vec<u8>| last < &boundary)
        {
            boundaries.push(boundary);
        }
    }
    if boundaries.is_empty() {
        return Ok(vec![ScanRange { start, end }]);
    }
    let mut ranges = Vec::with_capacity(boundaries.len() + 1);
    let mut current = start;
    for boundary in boundaries {
        ranges.push(ScanRange {
            start: current.clone(),
            end: Some(boundary.clone()),
        });
        current = boundary;
    }
    ranges.push(ScanRange {
        start: current,
        end,
    });
    Ok(ranges)
}

/// The key that sorts immediately after `key`, within the same prefix length.
fn successor(key: &[u8]) -> Vec<u8> {
    let mut next = key.to_vec();
    for index in (0..next.len()).rev() {
        if next[index] < 0xFF {
            next[index] += 1;
            next.truncate(index + 1);
            return next;
        }
    }
    // Every byte is 0xFF; no key sorts after this one within its length.
    next.push(0xFF);
    next
}

/// A chunk of the work of one parallel scan: the key range that a worker
/// reads, and its place in the scan.
#[derive(Clone)]
struct ScanChunk {
    start: Vec<u8>,
    end: Option<Vec<u8>>,
}

/// The expression context that a worker of a parallel scan evaluates under.
///
/// It is the statement's parameters, its clock, and its masking key, and
/// nothing else: no enclosing row and no subquery engine. A scan filter is
/// resolved before execution — every correlated subquery became a join — so no
/// expression a worker sees can reach either. Making that structural, rather
/// than relying on a convention, is what lets the worker cross a thread
/// boundary: the subquery engine is not `Sync` and is never borrowed here.
#[derive(Clone, Copy)]
struct WorkerContext<'a> {
    parameters: &'a [Value],
    now: i64,
    token_key: Option<[u8; 32]>,
    tenant: Option<u64>,
}

impl<'a> WorkerContext<'a> {
    fn of(context: &Context<'a>) -> WorkerContext<'a> {
        WorkerContext {
            parameters: context.parameters,
            now: context.now,
            token_key: context.token_key,
            tenant: context.tenant,
        }
    }

    fn context(&self) -> Context<'a> {
        Context {
            parameters: self.parameters,
            now: self.now,
            token_key: self.token_key,
            tenant: self.tenant,
            outer: &[],
            subqueries: None,
        }
    }
}

/// The parts of a [`Runtime`] that a worker thread may hold.
///
/// A `Runtime` carries the statement's `Context`, which owns the subquery
/// engine and is therefore not `Sync`, so it cannot cross a thread boundary.
/// Everything else in it can. A worker of a parallel index scan evaluates only
/// row-local expressions — the filter, the policy, the masks, the audit rules —
/// and none of them can reach a subquery once the plan is resolved, so the
/// worker rebuilds a `Runtime` with a context that holds no subquery engine.
/// This is the same substitution `WorkerContext` makes for the row-key
/// parallel scan.
struct WorkerRuntime<'a> {
    engine: &'a dyn Store,
    budget: &'a Budget,
    keyring: Option<Arc<Keyring>>,
    tenant: Option<u64>,
    tenant_max_bytes: u64,
    tenant_max_rows: u64,
    columnar_zone_maps: bool,
    columnar_vectorized: bool,
    policy_audit: bool,
    graph_limits: crate::ml::GraphLimits,
    context: WorkerContext<'a>,
}

impl<'a> WorkerRuntime<'a> {
    fn of(runtime: &Runtime<'a>) -> Self {
        WorkerRuntime {
            engine: runtime.engine,
            budget: runtime.budget,
            keyring: runtime.keyring.clone(),
            tenant: runtime.tenant,
            tenant_max_bytes: runtime.tenant_max_bytes,
            tenant_max_rows: runtime.tenant_max_rows,
            columnar_zone_maps: runtime.columnar_zone_maps,
            columnar_vectorized: runtime.columnar_vectorized,
            policy_audit: runtime.policy_audit,
            graph_limits: runtime.graph_limits,
            context: WorkerContext::of(&runtime.context),
        }
    }

    fn runtime(&self) -> Runtime<'a> {
        Runtime {
            engine: self.engine,
            context: self.context.context(),
            budget: self.budget,
            keyring: self.keyring.clone(),
            tenant: self.tenant,
            tenant_max_bytes: self.tenant_max_bytes,
            tenant_max_rows: self.tenant_max_rows,
            columnar_zone_maps: self.columnar_zone_maps,
            columnar_vectorized: self.columnar_vectorized,
            policy_audit: self.policy_audit,
            profile: None,
            // A worker does not split again: the ranges are already cut.
            parallelism: 1,
            // A worker reads a collection's range, never an external table, so
            // there are no connectors or transports for it to consult.
            connectors: None,
            transports: None,
            s3: None,
            object_store: None,
            graph_limits: self.graph_limits,
        }
    }
}

/// Read one chunk of a full scan, decode its rows, and apply the scan's own
/// row work to each of them.
///
/// `accept_row` is row-local: its policy predicate, its masks, its filter, and
/// its audit rules read only the row and the statement context. Keeping it on
/// the worker is what makes a parallel scan worth having — the alternative,
/// applying it on the single emitting thread, pays the whole per-row cost in
/// one thread and erases the gain of the workers. The only effect that leaves
/// the row is an audit rule's counter, and `PolicyDecision::matched` is an
/// `Arc<AtomicU64>` precisely so several workers can increment it.
#[allow(clippy::too_many_arguments)]
fn run_scan_chunk(
    scan: &Scan,
    engine: &dyn Store,
    budget: &Budget,
    context: &WorkerContext<'_>,
    codec: &RowCodec,
    decode_needed: Option<&[bool]>,
    audit: &[&crate::plan::AuditRule],
    program: Option<&crate::compile::Program>,
    chunk: &ScanChunk,
) -> SpydResult<Vec<Row>> {
    let mut rows = Vec::new();
    let mut cursor = Some(chunk.start.clone());
    while let Some(start) = cursor {
        budget.check_deadline()?;
        let batch = engine.scan_batch(&start, chunk.end.as_deref(), PARALLEL_BATCH_ROWS)?;
        cursor = batch.resume;
        for (key, value) in batch.entries {
            let row = codec.decode_stored(engine, &key, &value, decode_needed)?;
            let context = context.context();
            if let Some(row) = accept_row_with_program(scan, &context, audit, program, row, false)?
            {
                rows.push(row);
            }
        }
    }
    Ok(rows)
}

/// Read one range of a columnar collection's segments and turn them into rows.
///
/// This is the columnar half of a parallel scan, and it mirrors the sequential
/// columnar scan exactly: the same zone-map skip, the same chunk predicate, the
/// same `accept_row` work. A segment is immutable and independent, so a range
/// of segment keys can be read on its own thread and its rows handed back in
/// segment order. The zone-map skip, the policy, the masks, the filter, and the
/// audit count all stay on the worker, because each of them is row-local; the
/// audit counters are `Arc<AtomicU64>`, so two workers may count one decision
/// together.
///
/// `touched` is the statement's mutation stamp: a segment it does not name has
/// never had an ordinal superseded, so every row of it is live and the proof is
/// not paid. A named segment proves each ordinal by rebuilding its row key,
/// which is the sequential scan's own rule.
#[allow(clippy::too_many_arguments)]
fn run_segment_chunk(
    scan: &Scan,
    engine: &dyn Store,
    budget: &Budget,
    context: &WorkerContext<'_>,
    codec: &RowCodec,
    decode_needed: Option<&[bool]>,
    audit: &[&crate::plan::AuditRule],
    program: Option<&crate::compile::Program>,
    zone_maps: bool,
    chunk: &ScanChunk,
    touched: Option<&crate::columnar::MutationStamp>,
) -> SpydResult<Vec<Row>> {
    let layout = codec.columnar_layout();
    let mut masked = vec![false; layout.fields.len()];
    for (position, _) in &scan.masks {
        if let Some(masked) = masked.get_mut(*position) {
            *masked = true;
        }
    }
    // The predicate is resolved once per range, not once per segment: the
    // filter is the same for every row of the scan.
    let predicate = scan
        .filter
        .as_ref()
        .and_then(|filter| crate::vector::compile(filter, &masked, &context.context()));
    // The columns the predicate reads, as the only ones a first pass needs.
    // A scan of a selective filter otherwise builds a `Value` for every cell of
    // every reported column and throws away all but one in sixty-four of them.
    let predicate_columns: Vec<usize> = match (&predicate, &scan.filter) {
        (Some(_), Some(filter)) => {
            let mut columns = Vec::new();
            filter.columns(&mut columns);
            columns.sort_unstable();
            columns.dedup();
            columns
        }
        _ => Vec::new(),
    };
    // Phase one is only worth it when the predicate reads *fewer* columns than
    // the scan reports: with every column in the predicate there is nothing to
    // defer, and the second decode would repeat the first.
    let two_phase = decode_needed.is_some_and(|needed| {
        let reported = needed.iter().filter(|needed| **needed).count();
        !predicate_columns.is_empty() && predicate_columns.len() < reported
    });
    // Whether an ordinal is the row it was written as. A segment the mutation
    // stamp does not name has never had an ordinal superseded, so the answer is
    // yes for every row of it and costs nothing. A named segment proves each
    // ordinal by rebuilding the row's key and comparing its pointer, which is
    // what the sequential scan does for those rows.
    let proves_visibility = touched.is_some();
    let mut rows = Vec::new();
    let mut cursor = Some(chunk.start.clone());
    while let Some(start) = cursor {
        budget.check_deadline()?;
        let batch = engine.scan_keys_batch(&start, chunk.end.as_deref(), SEGMENT_BATCH)?;
        cursor = batch.resume;
        for key in batch.keys {
            budget.check_deadline()?;
            let segment = columnar::segment_number(&key)?;
            if let Some(filter) = &scan.filter
                && zone_maps
                && scan.security_filter.is_none()
                && scan.audit_rules.is_empty()
            {
                let stats_key = columnar::stats_key(codec.tenant(), scan.collection.id, segment);
                // A damaged statistic is ignored, exactly as the sequential
                // scan ignores it: a bad zone map may cost a read, never an
                // answer.
                if let Some(stats) = engine.get(&stats_key)?
                    && let Ok(stats) = columnar::decode_stats(&layout, &stats)
                    && crate::zonemap::can_skip(
                        filter,
                        &stats,
                        layout.fields,
                        &masked,
                        &context.context(),
                    )?
                {
                    continue;
                }
            }
            let Some(value) = engine.get(&key)? else {
                continue;
            };
            let mut kept: Option<Vec<u32>> = None;
            let decoded = if two_phase && predicate.is_some() {
                // Only the predicate's own columns, then the kept ordinals of
                // the rest. The predicate column is read whole because every
                // row has to be tested; the reported columns are built for the
                // rows that survive.
                let mut first = vec![false; layout.fields.len()];
                for position in &predicate_columns {
                    if let Some(slot) = first.get_mut(*position) {
                        *slot = true;
                    }
                }
                let head = columnar::decode_batch_selected(&layout, &value, Some(&first))?;
                let Some(predicate) = predicate.as_ref() else {
                    return Err(SpydError::Internal(
                        "a two-phase scan has no predicate".to_owned(),
                    ));
                };
                let truth = predicate.evaluate(&head);
                let keep: Vec<u32> = (0..head.row_count)
                    .filter(|ordinal| truth.yes[*ordinal] != 0)
                    .map(|ordinal| ordinal as u32)
                    .collect();
                if keep.is_empty() {
                    continue;
                }
                let mut already = vec![false; layout.fields.len()];
                for position in &predicate_columns {
                    if let Some(slot) = already.get_mut(*position) {
                        *slot = true;
                    }
                }
                let decoded = columnar::decode_batch_masked(
                    &layout,
                    &value,
                    decode_needed,
                    &keep,
                    &already,
                    head,
                )?;
                kept = Some(keep);
                decoded
            } else {
                columnar::decode_batch_selected(&layout, &value, decode_needed)?
            };
            // A two-phase decode has already applied the filter, to the
            // columns it decoded whole. The row it hands on carries those
            // columns for the kept ordinals and nulls elsewhere, so the filter
            // must **not** run again on it: a second pass over a half-built row
            // would compare a null it never decoded.
            let applied = two_phase;
            let truth = if applied {
                None
            } else {
                predicate
                    .as_ref()
                    .map(|predicate| predicate.evaluate(&decoded))
            };
            // A kept list is sparse, so it is walked by index; the common path
            // walks every ordinal without allocating a list of them.
            for step in 0..kept.as_ref().map_or(decoded.row_count, Vec::len) {
                let ordinal = match &kept {
                    Some(keep) => keep[step] as usize,
                    None => step,
                };
                budget.check_deadline_every(ordinal)?;
                if truth.as_ref().is_some_and(|truth| truth.yes[ordinal] == 0) {
                    continue;
                }
                // A segment the stamp names may have superseded this ordinal.
                // Prove it the way the sequential scan does: rebuild the row's
                // key and require its pointer to be this very ordinal. Checked
                // before the row is built, because a superseded ordinal must
                // neither be reported nor counted.
                if proves_visibility && touched.is_some_and(|stamp| stamp.touches(segment)) {
                    let mut key_row = vec![Value::Null; codec.fields.len()];
                    for position in &codec.key {
                        key_row[*position] = decoded.columns[*position][ordinal].clone();
                    }
                    let row_key = codec.row_key(&key_row)?;
                    let pointer = columnar::encode_pointer(columnar::Pointer {
                        segment,
                        ordinal: ordinal as u32,
                    });
                    if engine.get(&row_key)?.as_deref() != Some(pointer.as_slice()) {
                        continue;
                    }
                }
                let row = decoded.row_selected(ordinal, decode_needed);
                let context = context.context();
                // No per-row budget charge here: the rows of one range are
                // handed to the operator that consumes them, and that operator
                // charges what it holds. This matches the row-key parallel
                // scan, so both layouts account for memory the same way.
                if let Some(row) = accept_row_with_program(
                    scan,
                    &context,
                    audit,
                    if truth.is_some() || applied {
                        None
                    } else {
                        program
                    },
                    row,
                    truth.is_some() || applied,
                )? {
                    rows.push(row);
                }
            }
        }
    }
    Ok(rows)
}

/// Whether the row work of `scan` evaluates an expression that still holds a
/// subquery.
///
/// The plan resolver rewrites most correlated subqueries into joins, but a
/// subquery in a projection or a correlated `in` can reach a scan's filter.
/// Such a scan must run on the statement's thread, because the engine that
/// runs a subquery is not `Sync`.
fn scan_reads_a_subquery(scan: &Scan) -> bool {
    fn holds(expr: Option<&Expr>) -> bool {
        let mut found = false;
        if let Some(expr) = expr {
            expr.visit(&mut |node| {
                if matches!(
                    node,
                    Expr::InSubquery { .. }
                        | Expr::Exists { .. }
                        | Expr::Scalar { .. }
                        | Expr::InSpilled { .. }
                ) {
                    found = true;
                }
            });
        }
        found
    }
    holds(scan.filter.as_ref())
        || holds(scan.security_filter.as_ref())
        || scan.masks.iter().any(|(_, mask)| holds(Some(mask)))
        || scan
            .audit_rules
            .iter()
            .any(|rule| holds(Some(&rule.condition)) || holds(rule.log.as_ref()))
}

/// One range of a scan split, and how many rows it holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SplitRange {
    /// The half-open key range of the split.
    pub range: (Vec<u8>, Option<Vec<u8>>),
    /// The rows that a scan of the range returns.
    pub rows: u64,
}

/// Report how a plan's full scan would be split, and how many rows each range
/// holds.
///
/// This exists to make the *balance* of the split observable. A split whose
/// cuts all land in one corner of the table is still correct, so no
/// differential test can see it; the only symptom is that parallelism buys
/// nothing. `None` means the plan is not a splittable full scan.
pub fn split_report(
    plan: &Plan,
    runtime: &Runtime<'_>,
    workers: usize,
) -> SpydResult<Option<Vec<SplitRange>>> {
    let Plan::Scan(scan) = plan else {
        return Ok(None);
    };
    if workers <= 1
        // The same two accesses `open_parallel_scan` accepts: a full scan and
        // the primary-key range that is that scan with both ends shortened.
        || !matches!(
            scan.access,
            crate::plan::Access::Full | crate::plan::Access::Primary(_)
        )
        || scan.hint_index.is_some()
        || scan.materialized.is_some()
        // A collection with read-time downsampling rolls an old row up into a
        // bucket, so the rows a scan delivers are not the rows that were
        // stored. The rollup is the `DownsampleOperator`'s work, and a scan
        // that the parallel operator takes would never reach it.
        || !scan.collection.downsample.is_empty()
        // A filter, a policy, or an audit rule that still holds a subquery
        // needs the statement's subquery engine, which is not `Sync` and
        // cannot cross a thread boundary. Such a scan stays sequential.
        || scan_reads_a_subquery(scan)
    {
        return Ok(None);
    }
    // A columnar collection splits by segment rather than by row key, and a
    // segment is the unit of its scan, so its report is its segment ranges.
    if scan.collection.can_scan_segments() {
        let codec = RowCodec::new(Arc::clone(&scan.collection))
            .with_keyring(runtime.keyring.clone())
            .with_tenant(runtime.tenant);
        if !columnar_is_append_only(&codec, runtime.engine)? {
            return Ok(None);
        }
        let prefix = columnar::collection_prefix(codec.tenant(), scan.collection.id);
        let end = prefix_end(&prefix);
        let ranges = split_segment_keys(runtime.engine, prefix, end, workers.saturating_mul(4))?;
        if ranges.len() <= 1 {
            return Ok(None);
        }
        let mut report = Vec::with_capacity(ranges.len());
        for range in ranges {
            let mut cursor = Some(range.start.clone());
            let mut rows = 0u64;
            while let Some(from) = cursor {
                let batch =
                    runtime
                        .engine
                        .scan_keys_batch(&from, range.end.as_deref(), SEGMENT_BATCH)?;
                rows += batch.keys.len() as u64;
                cursor = batch.resume;
            }
            report.push(SplitRange {
                range: (range.start, range.end),
                rows,
            });
        }
        return Ok(Some(report));
    }
    let codec = RowCodec::new(Arc::clone(&scan.collection))
        .with_keyring(runtime.keyring.clone())
        .with_tenant(runtime.tenant);
    let prefix = codec.row_prefix();
    let end = prefix_end(&prefix);
    // Four ranges per worker: enough that a range which finishes early is
    // replaced by another, and few enough that the split stays cheap.
    let ranges = split_scan(runtime.engine, prefix, end, workers.saturating_mul(4))?;
    let mut report = Vec::with_capacity(ranges.len());
    for range in ranges {
        let mut cursor = Some(range.start.clone());
        let mut rows = 0u64;
        while let Some(from) = cursor {
            let batch = runtime
                .engine
                .scan_keys_batch(&from, range.end.as_deref(), SCAN_BATCH)?;
            rows += batch.keys.len() as u64;
            cursor = batch.resume;
        }
        report.push(SplitRange {
            range: (range.start, range.end),
            rows,
        });
    }
    Ok(Some(report))
}

/// Open a full scan across several threads, or `None` when the scan is not
/// safe or not worth splitting.
///
/// A scan is split only when it reads the whole collection by key range. An
/// index, full-text, vector, or geo access path names its rows rather than a
/// key range; a columnar collection is read segment by segment; and a scan
/// with a hint or a materialized view has an access path of its own. Every
/// other shape keeps the sequential operator, so its answer and its cost are
/// unchanged.
/// Whether a scan's operator would be the parallel one.
///
/// `open_parallel_scan` decides this, and a caller that wants to know whether a
/// shape is actually read on several threads must ask the same question. The
/// split *report* is not that question: it says the planner would split the
/// scan, and a range once had a report and a sequential operator at the same
/// time.
pub fn scan_is_parallel(scan: &Scan, runtime: &Runtime<'_>, workers: usize) -> SpydResult<bool> {
    Ok(open_parallel_scan(scan, runtime, workers)?.is_some())
}

fn open_parallel_scan<'a>(
    scan: &'a Scan,
    runtime: &'a Runtime<'a>,
    workers: usize,
) -> SpydResult<Option<Box<dyn Operator + 'a>>> {
    // A full scan and a **range** of the primary key are both a walk of the
    // collection's segments in key order: a range is that walk with both ends
    // shortened, so it splits the same way and each worker answers only the
    // rows inside its own range. A point lookup is not a range — it is the
    // narrowest one, and it resolves to `Access::Primary` with the whole key
    // fixed. Splitting it starts a thread per worker to read no row at all, and
    // it broke strict serialisability: a transaction that reads one row must
    // see one snapshot, and that was a real regression, not a slow path.
    let wide_range = match &scan.access {
        Access::Full => true,
        Access::Primary(range) => range.low.is_some() || range.high.is_some(),
        _ => false,
    };
    if workers <= 1
        || !wide_range
        || scan.hint_index.is_some()
        || scan.materialized.is_some()
        // A filter, a policy, or an audit rule that still holds a subquery
        // needs the statement's subquery engine, which is not `Sync` and
        // cannot cross a thread boundary. Such a scan stays sequential.
        || scan_reads_a_subquery(scan)
    {
        return Ok(None);
    }
    // A columnar collection splits by segment: a segment is immutable and
    // independent, so a range of segment keys is read on its own thread and
    // its rows handed back in segment order. A collection that has seen an
    // update or a delete needs each ordinal proved live, and the mutation stamp
    // says which segments that proof is owed for: every other segment is the
    // rows it was written as, exactly as in an append-only collection. Refusing
    // all of them cost the whole query its parallelism — a scan, a count and a
    // grouped aggregate over one deleted row all ran on one thread.
    if scan.collection.can_scan_segments() {
        let codec = RowCodec::new(Arc::clone(&scan.collection))
            .with_keyring(runtime.keyring.clone())
            .with_tenant(runtime.tenant);
        let append_only = columnar_is_append_only(&codec, runtime.engine)?;
        let touched = if append_only {
            None
        } else {
            crate::columnar::MutationStamp::read(
                runtime.engine,
                runtime.tenant,
                scan.collection.id,
            )?
        };
        let prefix = columnar::collection_prefix(codec.tenant(), scan.collection.id);
        let end = prefix_end(&prefix);
        let ranges = split_segment_keys(runtime.engine, prefix, end, workers)?;
        if ranges.len() <= 1 {
            return Ok(None);
        }
        let mut needed = scan.needed.clone();
        for position in &codec.key {
            needed[*position] = true;
        }
        let audit = policy_audit_rules(scan, runtime)?;
        return Ok(Some(Box::new(ParallelScanOperator {
            touched,
            scan,
            runtime,
            codec,
            decode_needed: Some(needed),
            chunks: VecDeque::from(
                ranges
                    .into_iter()
                    .map(|range| ScanChunk {
                        start: range.start,
                        end: range.end,
                    })
                    .collect::<Vec<_>>(),
            ),
            buffered: VecDeque::new(),
            workers,
            audit,
            filter_program: scan.filter.as_ref().and_then(crate::compile::compile),
            segments: true,
        })));
    }
    let codec = RowCodec::new(Arc::clone(&scan.collection))
        .with_keyring(runtime.keyring.clone())
        .with_tenant(runtime.tenant);
    let prefix = codec.row_prefix();
    let end = prefix_end(&prefix);
    // More chunks than workers keeps every thread busy when the ranges are
    // uneven, and a smaller chunk keeps the memory of one round small.
    let ranges = split_scan(runtime.engine, prefix, end, workers)?;
    if ranges.len() <= 1 {
        return Ok(None);
    }
    // `scan.needed` already includes every column the filter, the policy, and
    // the masks read (the optimizer adds them), so a worker may decode just
    // those and `accept_row` clears the rest after it has decided.
    let decode_needed = scan
        .needed
        .iter()
        .any(|needed| !needed)
        .then(|| scan.needed.clone());
    let audit = policy_audit_rules(scan, runtime)?;
    Ok(Some(Box::new(ParallelScanOperator {
        touched: None,
        scan,
        runtime,
        codec,
        decode_needed,
        audit,
        chunks: VecDeque::from(
            ranges
                .into_iter()
                .map(|range| ScanChunk {
                    start: range.start,
                    end: range.end,
                })
                .collect::<Vec<_>>(),
        ),
        buffered: VecDeque::new(),
        workers,
        filter_program: scan.filter.as_ref().and_then(crate::compile::compile),
        segments: false,
    })))
}

/// A scan whose chunks are read and decoded by several threads.
///
/// The chunks are ordered and disjoint, and the operator emits them in chunk
/// order, so the sequence of rows is exactly the sequence a sequential scan
/// would produce. One round of work reads at most `workers` chunks, which
/// bounds the memory the scan holds to one round; the rounds themselves run
/// on scoped threads, so a worker can borrow the statement's store and codec
/// without copying them.
struct ParallelScanOperator<'a> {
    scan: &'a Scan,
    runtime: &'a Runtime<'a>,
    codec: RowCodec,
    decode_needed: Option<Vec<bool>>,
    chunks: VecDeque<ScanChunk>,
    buffered: VecDeque<Row>,
    workers: usize,
    /// The scan's own filter, compiled once.
    ///
    /// The plan resolver pushes a filter into the scan so the scan can bound
    /// its index, skip segments by their zone map, and run a chunk predicate.
    /// When none of those applies the scan still evaluates the filter per row,
    /// and doing that through the compiled program rather than the tree is
    /// exactly the cost the compiler exists to remove.
    /// The policy audit rules of this scan, resolved once when the operator
    /// is opened. Resolving them per row would re-evaluate the `log:`
    /// expression of the policy for every row, on the single thread that
    /// emits, and that serialization erased the gain of the workers.
    audit: Vec<&'a crate::plan::AuditRule>,
    /// The scan's own filter, compiled once for every worker.
    ///
    /// A scan with a pushed-down filter runs the filter on the worker, and the
    /// worker used the tree for it. Handing it the compiled program is the
    /// point of the compiler.
    filter_program: Option<crate::compile::Program>,
    /// A segment scan splits by segment instead of by row key. A segment the
    /// mutation stamp does not name has never had an ordinal superseded, so
    /// every row of it is live; a named segment proves each ordinal by
    /// rebuilding its row key. Both are the sequential scan's own rule.
    segments: bool,
    /// The segments a write has superseded an ordinal in, or `None` when the
    /// collection is append-only and no ordinal can have been superseded.
    touched: Option<crate::columnar::MutationStamp>,
}

impl<'a> ParallelScanOperator<'a> {
    /// Read and decode one round of chunks, in parallel when a thread can
    /// start and on this thread when it cannot. A host that refuses a thread
    /// must not refuse the query.
    fn run_round(&mut self) -> SpydResult<()> {
        let count = self.workers.min(self.chunks.len());
        if count == 0 {
            return Ok(());
        }
        let chunks: Vec<ScanChunk> = self.chunks.drain(..count).collect();
        let codec = &self.codec;
        let decode_needed = self.decode_needed.as_deref();
        let audit = &self.audit;
        let scan = self.scan;
        let engine = self.runtime.engine;
        let budget = self.runtime.budget;
        // A scan filter is resolved before execution: a correlated subquery
        // becomes a join, so no expression a worker evaluates can reach the
        // subquery engine. That is what lets the context cross a thread
        // boundary, which the engine holder itself cannot.
        let context = WorkerContext::of(&self.runtime.context);
        let context = &context;
        let segments = self.segments;
        let program = self.filter_program.as_ref();
        let zone_maps = self.runtime.columnar_zone_maps;
        let touched = self.touched.as_ref();
        let mut results: Vec<Option<SpydResult<Vec<Row>>>> = (0..count).map(|_| None).collect();
        // A chunk whose thread cannot start is read on this thread. A host
        // that refuses a thread under load must slow the query down, never
        // fail it: thread creation can fail with a temporary resource error
        // for reasons that have nothing to do with the statement.
        let mut on_this_thread = Vec::new();
        std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(count);
            for (index, chunk) in chunks.into_iter().enumerate() {
                let own = chunk.clone();
                match std::thread::Builder::new()
                    .name(format!("spyd-scan-{index}"))
                    .stack_size(2 * 1024 * 1024)
                    .spawn_scoped(scope, move || {
                        let result = if segments {
                            run_segment_chunk(
                                scan,
                                engine,
                                budget,
                                context,
                                codec,
                                decode_needed,
                                audit,
                                program,
                                zone_maps,
                                &own,
                                touched,
                            )
                        } else {
                            run_scan_chunk(
                                scan,
                                engine,
                                budget,
                                context,
                                codec,
                                decode_needed,
                                audit,
                                program,
                                &own,
                            )
                        };
                        (index, result)
                    }) {
                    Ok(handle) => handles.push(handle),
                    Err(_) => on_this_thread.push((index, chunk)),
                }
            }
            for handle in handles {
                if let Ok((index, result)) = handle.join() {
                    results[index] = Some(result);
                }
            }
        });
        for (index, chunk) in on_this_thread {
            results[index] = Some(if segments {
                run_segment_chunk(
                    scan,
                    engine,
                    budget,
                    context,
                    codec,
                    decode_needed,
                    audit,
                    program,
                    zone_maps,
                    &chunk,
                    touched,
                )
            } else {
                run_scan_chunk(
                    scan,
                    engine,
                    budget,
                    context,
                    codec,
                    decode_needed,
                    audit,
                    program,
                    &chunk,
                )
            });
        }
        for (index, result) in results.into_iter().enumerate() {
            let rows = result.unwrap_or_else(|| {
                Err(SpydError::Internal(format!(
                    "the worker {index} of a parallel scan stopped without a result"
                )))
            })?;
            self.buffered.extend(rows);
        }
        Ok(())
    }
}

impl Operator for ParallelScanOperator<'_> {
    fn next(&mut self) -> SpydResult<Option<Row>> {
        if let Some(row) = self.buffered.pop_front() {
            return Ok(Some(row));
        }
        match self.next_batch(1)? {
            Some(mut rows) => Ok(rows.pop()),
            None => Ok(None),
        }
    }

    fn next_batch(&mut self, limit: usize) -> SpydResult<Option<Vec<Row>>> {
        self.runtime.budget.check_deadline()?;
        // A round can produce no row even when the chunks hold rows: the
        // filter of the scan or a row policy can reject every row of a
        // round. The scan is done only when there is no chunk left, not when
        // the buffer happens to be empty.
        while self.buffered.is_empty() && !self.chunks.is_empty() {
            self.run_round()?;
            self.runtime.budget.check_deadline()?;
        }
        if self.buffered.is_empty() {
            return Ok(None);
        }
        let limit = limit.max(1).min(self.buffered.len());
        let rows: Vec<Row> = self.buffered.drain(..limit).collect();
        Ok(Some(rows))
    }
}

// -------------------------------------------------------------- operators

/// A scan of a table whose rows are read from outside the database.
///
/// The declaration is resolved when the operator opens, not when the plan was
/// built, so a location that has changed is read as it is now. A failure to
/// read is a statement error rather than an empty answer: a pipeline that
/// reports "no rows" for "the file is gone" loses data quietly.
struct ExternalOperator<'a> {
    /// The rows, read in one batch when the operator opened.
    ///
    /// An external table is read whole because the connector layer already
    /// holds a body: a CSV or a JSON file is one buffer, and a Parquet file
    /// must be read by footer first. Streaming a batch at a time from a
    /// `Source` is what a remote endpoint would use, and it is the same
    /// interface.
    rows: std::vec::IntoIter<Row>,
    runtime: &'a Runtime<'a>,
}

impl<'a> ExternalOperator<'a> {
    /// Open a scan of `table`, proving it can be read before the first row.
    fn open(
        table: &'a crate::catalog::ExternalTableSchema,
        runtime: &'a Runtime<'a>,
    ) -> SpydResult<ExternalOperator<'a>> {
        let rows = read_external(table, runtime)?;
        Ok(ExternalOperator {
            rows: rows.into_iter(),
            runtime,
        })
    }
}

impl Operator for ExternalOperator<'_> {
    fn next(&mut self) -> SpydResult<Option<Row>> {
        self.runtime.budget.check_deadline()?;
        Ok(self.rows.next())
    }

    fn next_batch(&mut self, limit: usize) -> SpydResult<Option<Vec<Row>>> {
        self.runtime.budget.check_deadline()?;
        let limit = limit.max(1);
        let mut rows = Vec::new();
        while rows.len() < limit {
            match self.rows.next() {
                Some(row) => rows.push(row),
                None => break,
            }
        }
        Ok((!rows.is_empty()).then_some(rows))
    }
}

struct TableFunctionOperator<'a> {
    rows: std::vec::IntoIter<Row>,
    runtime: &'a Runtime<'a>,
}

impl<'a> TableFunctionOperator<'a> {
    fn open(
        arguments: &'a [Expr],
        body: &'a crate::udf_exec::TableFunctionBody,
        runtime: &'a Runtime<'a>,
    ) -> SpydResult<TableFunctionOperator<'a>> {
        let mut arg_values = Vec::with_capacity(arguments.len());
        for arg in arguments {
            arg_values.push(arg.eval(&[], &runtime.context)?);
        }
        let rows = crate::udf_exec::eval_table_function(body, &arg_values, runtime)?;
        Ok(TableFunctionOperator {
            rows: rows.into_iter(),
            runtime,
        })
    }
}

impl Operator for TableFunctionOperator<'_> {
    fn next(&mut self) -> SpydResult<Option<Row>> {
        self.runtime.budget.check_deadline()?;
        Ok(self.rows.next())
    }

    fn next_batch(&mut self, limit: usize) -> SpydResult<Option<Vec<Row>>> {
        self.runtime.budget.check_deadline()?;
        let limit = limit.max(1);
        let mut rows = Vec::new();
        while rows.len() < limit {
            match self.rows.next() {
                Some(row) => rows.push(row),
                None => break,
            }
        }
        Ok((!rows.is_empty()).then_some(rows))
    }
}

/// Prove a declaration can be read, without reading every row.
///
/// This is what `CREATE EXTERNAL TABLE` runs: it resolves the location and
/// reads enough to learn the columns, so a typo in a path or a format that
/// cannot be parsed is refused by the statement that wrote it rather than by
/// the first query. A streaming or lake declaration is checked for its shape
/// only, because consuming a topic at create time would advance it.
pub fn verify_external(
    table: &crate::catalog::ExternalTableSchema,
    connectors: &spyd_connect::Connectors,
    transports: &std::sync::Arc<spyd_connect::transport::TransportChain>,
    s3: Option<&spyd_connect::s3::S3Config>,
) -> SpydResult<()> {
    use spyd_connect::registry::{BuiltinReader, Registry, Spec};
    use spyd_connect::transport::Location;

    // A lake declaration is reached through its snapshot; its `format` names
    // the lake format (delta, iceberg, hudi), not the format of its data files,
    // which their extensions give.
    if table.using == "lake" {
        let Some(lake) = table
            .format
            .as_deref()
            .or_else(|| table.options.get("format").map(String::as_str))
        else {
            return Err(SpydError::InvalidArgument(format!(
                "the lake table `{}` names no format (delta, iceberg or hudi)",
                table.display()
            )));
        };
        spyd_connect::lake::LakeFormat::parse(lake).map_err(connect_error)?;
        // A lake table over a bucket needs an S3 store, and the check happens
        // now rather than on the first query: a declaration that names a bucket
        // this binary cannot reach is a mistake the statement that wrote it is
        // the right place to report.
        let location =
            spyd_connect::transport::Location::parse(&table.location).map_err(connect_error)?;
        if matches!(location, spyd_connect::transport::Location::Object { .. }) && s3.is_none() {
            return Err(SpydError::InvalidArgument(format!(
                "the lake table `{}` reads `{}`, and this binary has no S3 store \
                 configured: configure one with `install_s3`, or point the declaration \
                 at a local directory",
                table.display(),
                table.location
            )));
        }
        return Ok(());
    }
    // An archive is checked by opening its manifest: a truncated upload and a
    // complete one look the same until the rows are read, and a declaration
    // that names an incomplete archive is refused when it is created.
    if table.using == "archive" {
        let Some(config) = s3 else {
            return Err(SpydError::InvalidArgument(format!(
                "the archive `{}` reads `{}`, and this binary has no object store configured",
                table.display(),
                table.location
            )));
        };
        let location =
            spyd_connect::transport::Location::parse(&table.location).map_err(connect_error)?;
        let spyd_connect::transport::Location::Object { bucket, key } = location else {
            return Err(SpydError::InvalidArgument(format!(
                "the archive `{}` names `{}`, which is not an s3:// location",
                table.display(),
                table.location
            )));
        };
        let store: std::sync::Arc<dyn spyd_connect::store::ObjectStore> = std::sync::Arc::new(
            spyd_connect::s3::S3ObjectStore::new(config.for_bucket(&bucket)),
        );
        let archive = crate::archive::Archive::open(store, &key)?;
        for (name, _) in &table.columns {
            if !archive
                .fields()
                .iter()
                .any(|field| field.eq_ignore_ascii_case(name))
            {
                return Err(SpydError::InvalidArgument(format!(
                    "the archive `{}` declares the column `{name}`, which it does not hold",
                    table.display()
                )));
            }
        }
        return Ok(());
    }
    // A kind an installed connector answers is proven readable by that
    // connector, and only by it: the declaration's options are its to read.
    // This is what makes `USING kafka` a working surface when a broker is
    // installed and a refusal when one is not, rather than a table that is
    // created and then fails on every query.
    if let Some(connector) = connectors.get(&table.using) {
        let declaration = declaration_of(table);
        let schema = connector.schema(&declaration).map_err(connect_error)?;
        for (name, _) in &table.columns {
            if schema.position(name).is_none() {
                return Err(SpydError::InvalidArgument(format!(
                    "the external table `{}` declares the column `{name}`, which `{}` does not hold",
                    table.display(),
                    table.location
                )));
            }
        }
        return Ok(());
    }
    if table.using == "kafka" {
        return Err(SpydError::InvalidArgument(format!(
            "the external table `{}` reads the topic `{}` through a broker, and this binary has \
             no broker installed: a deployment supplies one with `install_connector`, or \
             schedules an Ingestor over the topic so its messages are written into a collection \
             and read from there",
            table.display(),
            table
                .options
                .get("topic")
                .map(String::as_str)
                .unwrap_or(&table.location)
        )));
    }
    let location = Location::parse(&table.location).map_err(connect_error)?;
    // A location that needs a transport this binary does not hold is refused
    // now, with the reason, rather than stored and failed on its first query.
    let needs_transport = matches!(location, Location::Object { .. } | Location::Http(_));
    if needs_transport && !transports.has_remote() {
        let scheme = match location {
            Location::Object { .. } => "an object store (s3://)",
            _ => "an HTTP transport (http:// and https://)",
        };
        return Err(SpydError::InvalidArgument(format!(
            "the external table `{}` reads `{}`, which needs {scheme}, and this binary has \
             none installed: a deployment installs one with `install_transport`",
            table.display(),
            table.location
        )));
    }
    let mut spec = Spec::at(location);
    if let Some(format) = &table.format {
        spec.format = Some(spyd_connect::Format::parse(format).map_err(connect_error)?);
    }
    if let Some(compression) = &table.compression {
        spec.compression =
            Some(spyd_connect::Compression::parse(compression).map_err(connect_error)?);
    }
    spec.options = table.options.clone();
    let registry = Registry::compile(
        spec,
        std::sync::Arc::new(BuiltinReader),
        transports.clone() as std::sync::Arc<dyn spyd_connect::Transport>,
    )
    .map_err(connect_error)?;
    for (name, _) in &table.columns {
        if registry.schema().position(name).is_none() {
            return Err(SpydError::InvalidArgument(format!(
                "the external table `{}` declares the column `{name}`, which `{}` does not hold",
                table.display(),
                table.location
            )));
        }
    }
    Ok(())
}

/// The declaration an installed connector reads.
///
/// A connector never sees a plan, an operator or a catalog, so this is the
/// whole of what it is given: the kind, the location, the options a person
/// wrote, and the columns and types they declared.
pub fn declaration_of(
    table: &crate::catalog::ExternalTableSchema,
) -> spyd_connect::Declaration<'_> {
    spyd_connect::Declaration {
        using: &table.using,
        location: &table.location,
        format: table.format.as_deref(),
        compression: table.compression.as_deref(),
        options: &table.options,
        columns: &table.columns,
    }
}

/// Read every row of an external table, in the order it declares.
///
/// The declaration is checked once here: every column it names must exist in
/// the data, and every value is coerced to the type it was declared with. A
/// column the data lacks is an error rather than a null, because a declaration
/// that does not match its file is a mistake somebody has to fix.
fn read_external(
    table: &crate::catalog::ExternalTableSchema,
    runtime: &Runtime<'_>,
) -> SpydResult<Vec<Row>> {
    use spyd_connect::Format;
    use spyd_connect::registry::{Registry, Spec};
    use spyd_connect::transport::Location;

    // A lake declaration is read through its snapshot, and its `format` names
    // the lake format rather than a file format, so it is handled before the
    // format readers see it.
    if table.using == "lake" {
        return read_lake(table, runtime);
    }
    // An archive is read from the object store it lives in, verified before a
    // row is answered. Nothing is restored: this is the same read an external
    // table does, over a bucket instead of a file.
    if table.using == "archive" {
        return read_archive(table, runtime);
    }
    let location = Location::parse(&table.location).map_err(connect_error)?;
    let mut spec = Spec::at(location);
    if let Some(format) = &table.format {
        spec.format = Some(Format::parse(format).map_err(connect_error)?);
    }
    if let Some(compression) = &table.compression {
        spec.compression =
            Some(spyd_connect::Compression::parse(compression).map_err(connect_error)?);
    }
    // The declared types are for the columns the table names, not for the
    // file's width: a declaration may read a subset of a file's columns, so the
    // reader infers the rest and the declared ones are coerced after.
    spec.declared = Vec::new();
    spec.options = table.options.clone();
    // A kind an installed connector answers is read by that connector, and the
    // declaration's options are its to read. This is the same seam that
    // refused the declaration when nothing was installed, so a table that was
    // created is a table that can be read.
    if let Some(connector) = runtime
        .connectors
        .and_then(|connectors| connectors.get(&table.using))
    {
        let declaration = declaration_of(table);
        let rows = connector.rows(&declaration).map_err(connect_error)?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let mut values = Vec::with_capacity(row.len());
            for (slot, value) in row.into_iter().enumerate() {
                let target = table.columns.get(slot).map(|(_, data_type)| data_type);
                match target {
                    Some(data_type) => values.push(crate::types::coerce(&value, data_type)?),
                    None => values.push(value),
                }
            }
            runtime.budget.take(row_size(&values))?;
            out.push(values);
        }
        return Ok(out);
    }
    let transports = runtime
        .transports
        .cloned()
        .unwrap_or_else(|| std::sync::Arc::new(spyd_connect::transport::TransportChain::local(0)));
    let registry = Registry::compile(
        spec,
        std::sync::Arc::new(spyd_connect::registry::BuiltinReader),
        transports,
    )
    .map_err(connect_error)?;
    let rows = registry.rows().map_err(connect_error)?;
    let inferred = registry.schema().clone();
    // The declared order wins over the file's order: a declaration that names
    // its columns is what a query reads by position.
    let mut positions = Vec::with_capacity(table.columns.len());
    for (name, _) in &table.columns {
        let position = registry.schema().position(name).ok_or_else(|| {
            SpydError::InvalidArgument(format!(
                "the external table `{}` declares the column `{name}`, which `{}` does not hold",
                table.display(),
                table.location
            ))
        })?;
        positions.push(position);
    }
    // A declared type is honoured by coercing the inferred value, which is what
    // keeps an identifier that looks like a number a string.
    let _ = &inferred;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let mut values = Vec::with_capacity(positions.len());
        for (slot, position) in positions.iter().enumerate() {
            let value = row.get(*position).cloned().unwrap_or(Value::Null);
            values.push(crate::types::coerce(&value, &table.columns[slot].1)?);
        }
        // A row an external table answers is charged to the statement the same
        // way a stored one is.
        runtime.budget.take(row_size(&values))?;
        out.push(values);
    }
    Ok(out)
}

/// Read every row of an archive from its object store.
///
/// The archive's manifest names its fields, so the declared columns are matched
/// by name and the rows are coerced to the types the declaration gave them: an
/// archive of a collection answers the collection's types, not JSON's.
fn read_archive(
    table: &crate::catalog::ExternalTableSchema,
    runtime: &Runtime<'_>,
) -> SpydResult<Vec<Row>> {
    // The store the archive is read through: the installed one when a test
    // provided it, otherwise the S3 client for the archive's own bucket.
    let store: std::sync::Arc<dyn spyd_connect::ObjectStore> = match runtime.object_store {
        Some(store) => std::sync::Arc::clone(store),
        None => {
            let Some(config) = runtime.s3 else {
                return Err(SpydError::InvalidArgument(format!(
                    "the archive `{}` reads `{}`, and this binary has no object store \
                         configured",
                    table.display(),
                    table.location
                )));
            };
            let location =
                spyd_connect::transport::Location::parse(&table.location).map_err(connect_error)?;
            let spyd_connect::transport::Location::Object { bucket, .. } = location else {
                return Err(SpydError::InvalidArgument(format!(
                    "the archive `{}` names `{}`, which is not an s3:// location",
                    table.display(),
                    table.location
                )));
            };
            std::sync::Arc::new(spyd_connect::s3::S3ObjectStore::new(
                config.for_bucket(&bucket),
            ))
        }
    };
    let location =
        spyd_connect::transport::Location::parse(&table.location).map_err(connect_error)?;
    // The bucket is used when the S3 client has to be built; a store installed
    // directly already serves it.
    let prefix = match &location {
        spyd_connect::transport::Location::Object { key, .. } => key.clone(),
        other => {
            return Err(SpydError::InvalidArgument(format!(
                "the archive `{}` names `{other}`, which is not an s3:// location",
                table.display()
            )));
        }
    };
    let archive = crate::archive::Archive::open(store, &prefix)?;
    let fields = archive.fields().to_vec();
    // The declared order wins over the archive's, so a query reads the columns
    // it named.
    let mut positions = Vec::with_capacity(table.columns.len());
    for (name, _) in &table.columns {
        let position = fields
            .iter()
            .position(|field| field.eq_ignore_ascii_case(name))
            .ok_or_else(|| {
                SpydError::InvalidArgument(format!(
                    "the archive `{}` declares the column `{name}`, which it does not hold",
                    table.display()
                ))
            })?;
        positions.push(position);
    }
    let rows = archive.rows()?;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let mut values = Vec::with_capacity(positions.len());
        for (slot, position) in positions.iter().enumerate() {
            let value = row.get(*position).cloned().unwrap_or(Value::Null);
            values.push(crate::types::coerce(&value, &table.columns[slot].1)?);
        }
        runtime.budget.take(row_size(&values))?;
        out.push(values);
    }
    Ok(out)
}

/// Read every row of a lake table, through its snapshot.
///
/// The declaration's options say which lake format and where its log is:
/// `format = "delta" | "iceberg" | "hudi"` and `location` naming the table
/// directory. The root is read from an object store when one is installed and
/// from the local filesystem otherwise, which is what makes a lake table on a
/// mounted volume testable without a bucket.
fn read_lake(
    table: &crate::catalog::ExternalTableSchema,
    runtime: &Runtime<'_>,
) -> SpydResult<Vec<Row>> {
    use spyd_connect::lake::LakeFormat;
    use spyd_connect::registry::Spec;
    use spyd_connect::transport::Location;

    let lake_format = table
        .options
        .get("format")
        .or(table.format.as_ref())
        .ok_or_else(|| {
            SpydError::InvalidArgument(format!(
                "the external table `{}` is a lake table and names no format \
                 (delta, iceberg or hudi)",
                table.display()
            ))
        })?;
    let lake_format = LakeFormat::parse(lake_format).map_err(connect_error)?;
    // A lake table is a directory of files plus a log. The store says where the
    // directory is: a bucket through the S3 client when one is configured, and a
    // path on this host otherwise, so a lake on a mounted volume and a lake in
    // MinIO are read by the same code.
    let location = Location::parse(&table.location).map_err(connect_error)?;
    let spec = Spec::at(Location::Body(std::sync::Arc::new(Vec::new())));
    let lake = match &location {
        Location::File(path) => {
            let store = LocalObjectStore::new(path.clone(), table.display());
            spyd_connect::lake::read(&store, lake_format, "", &spec).map_err(connect_error)?
        }
        Location::Object { bucket, key } => {
            // The declaration names the bucket and the prefix; the credentials
            // and the endpoint come from the store a deployment installed.
            let config = runtime
                .s3
                .ok_or_else(|| {
                    SpydError::InvalidArgument(format!(
                        "the lake table `{}` reads `s3://{bucket}/{key}`, and this binary has no \
                         S3 store configured: configure one with `install_s3`, or point the \
                         declaration at a local directory",
                        table.display()
                    ))
                })?
                .for_bucket(bucket);
            let store = spyd_connect::s3::S3ObjectStore::new(config);
            let prefix = if key.is_empty() {
                String::new()
            } else {
                format!("{}/", key.trim_end_matches('/'))
            };
            spyd_connect::lake::read(&store, lake_format, &prefix, &spec).map_err(connect_error)?
        }
        other => {
            return Err(SpydError::InvalidArgument(format!(
                "the lake table `{}` names `{other}`, which is neither a directory nor an \
                 s3:// bucket",
                table.display()
            )));
        }
    };
    let mut positions = Vec::with_capacity(table.columns.len());
    for (name, _) in &table.columns {
        let position = lake.schema.position(name).ok_or_else(|| {
            SpydError::InvalidArgument(format!(
                "the lake table `{}` declares the column `{name}`, which its snapshot does not hold",
                table.display()
            ))
        })?;
        positions.push(position);
    }
    let mut out = Vec::with_capacity(lake.rows.len());
    for row in lake.rows {
        let mut values = Vec::with_capacity(positions.len());
        for (slot, position) in positions.iter().enumerate() {
            let value = row.get(*position).cloned().unwrap_or(Value::Null);
            values.push(crate::types::coerce(&value, &table.columns[slot].1)?);
        }
        runtime.budget.take(row_size(&values))?;
        out.push(values);
    }
    Ok(out)
}

/// An object store over a directory on this host.
///
/// A lake table on a mounted volume is read through the same interface as one in
/// a bucket, so the snapshot logic and the readers are the same either way.
struct LocalObjectStore {
    root: std::path::PathBuf,
    bucket: String,
}

impl LocalObjectStore {
    fn new(root: std::path::PathBuf, bucket: String) -> LocalObjectStore {
        LocalObjectStore { root, bucket }
    }

    /// The full path a key names, refusing one that escapes the root.
    fn resolve(&self, key: &str) -> SpydResult<std::path::PathBuf> {
        if key.split('/').any(|part| part == "..") {
            return Err(SpydError::InvalidArgument(format!(
                "a lake key `{key}` escapes its table directory"
            )));
        }
        Ok(self.root.join(key))
    }
}

impl spyd_connect::store::ObjectStore for LocalObjectStore {
    fn get(&self, key: &str) -> spyd_connect::ConnectResult<Vec<u8>> {
        let path = self
            .resolve(key)
            .map_err(|error| spyd_connect::ConnectError::permanent(error.to_string()))?;
        std::fs::read(&path).map_err(|error| {
            spyd_connect::ConnectError::permanent(format!("`{}`: {error}", path.display()))
        })
    }

    fn get_range(&self, key: &str, start: u64, len: u64) -> spyd_connect::ConnectResult<Vec<u8>> {
        let path = self
            .resolve(key)
            .map_err(|error| spyd_connect::ConnectError::permanent(error.to_string()))?;
        use std::io::{Read, Seek, SeekFrom};
        let mut file = std::fs::File::open(&path).map_err(|error| {
            spyd_connect::ConnectError::permanent(format!("`{}`: {error}", path.display()))
        })?;
        file.seek(SeekFrom::Start(start)).map_err(|error| {
            spyd_connect::ConnectError::permanent(format!("`{}`: {error}", path.display()))
        })?;
        let mut body = vec![0u8; len as usize];
        let read = file.read(&mut body).map_err(|error| {
            spyd_connect::ConnectError::permanent(format!("`{}`: {error}", path.display()))
        })?;
        body.truncate(read);
        Ok(body)
    }

    fn list(&self, prefix: &str) -> spyd_connect::ConnectResult<Vec<spyd_connect::ObjectMeta>> {
        let mut out = Vec::new();
        let base = self
            .resolve(prefix)
            .map_err(|error| spyd_connect::ConnectError::permanent(error.to_string()))?;
        let directory = if base.is_dir() {
            base.clone()
        } else {
            base.parent().unwrap_or(&self.root).to_path_buf()
        };
        collect_files(&directory, &self.root, &mut out)?;
        Ok(out)
    }

    fn head(&self, key: &str) -> spyd_connect::ConnectResult<Option<spyd_connect::ObjectMeta>> {
        let path = self
            .resolve(key)
            .map_err(|error| spyd_connect::ConnectError::permanent(error.to_string()))?;
        match std::fs::metadata(&path) {
            Ok(metadata) if metadata.is_file() => Ok(Some(spyd_connect::ObjectMeta {
                key: key.to_owned(),
                len: metadata.len(),
                modified_ms: None,
                etag: None,
            })),
            _ => Ok(None),
        }
    }

    fn bucket(&self) -> &str {
        &self.bucket
    }
}

/// Every file under a directory, as keys relative to `root`.
fn collect_files(
    directory: &std::path::Path,
    root: &std::path::Path,
    out: &mut Vec<spyd_connect::ObjectMeta>,
) -> spyd_connect::ConnectResult<()> {
    let entries = std::fs::read_dir(directory).map_err(|error| {
        spyd_connect::ConnectError::permanent(format!("`{}`: {error}", directory.display()))
    })?;
    for entry in entries {
        let entry = entry.map_err(|error| {
            spyd_connect::ConnectError::permanent(format!("`{}`: {error}", directory.display()))
        })?;
        let path = entry.path();
        if path.is_dir() {
            collect_files(&path, root, out)?;
            continue;
        }
        let key = path
            .strip_prefix(root)
            .map(|relative| relative.to_string_lossy().replace('\\', "/"))
            .unwrap_or_else(|_| path.to_string_lossy().into_owned());
        let len = entry.metadata().map(|metadata| metadata.len()).unwrap_or(0);
        out.push(spyd_connect::ObjectMeta {
            key,
            len,
            modified_ms: None,
            etag: None,
        });
    }
    Ok(())
}

/// A connector error as a statement error.
///
/// The distinction the connector makes — retryable or permanent — becomes the
/// distinction the query layer makes: a retryable failure is reported as a
/// resource problem the caller may try again, a permanent one as an invalid
/// argument naming what to change.
fn connect_error(error: spyd_connect::ConnectError) -> SpydError {
    match error {
        spyd_connect::ConnectError::Retryable { message, .. } => {
            SpydError::Query(QueryError::ResourceBudgetExceeded(message))
        }
        other => SpydError::InvalidArgument(other.to_string()),
    }
}

struct ValuesOperator<'a> {
    rows: std::slice::Iter<'a, Row>,
}

impl Operator for ValuesOperator<'_> {
    fn next(&mut self) -> SpydResult<Option<Row>> {
        Ok(self.rows.next().cloned())
    }
}

struct LockRowsOperator<'a> {
    input: Box<dyn Operator + 'a>,
    targets: Vec<(RowCodec, Vec<usize>, crate::LockMode, crate::LockPolicy)>,
    runtime: &'a Runtime<'a>,
}

impl Operator for LockRowsOperator<'_> {
    fn next(&mut self) -> SpydResult<Option<Row>> {
        'rows: while let Some(row) = self.input.next()? {
            self.runtime.budget.check_deadline()?;
            let marker = self.runtime.engine.lock_marker();
            for (codec, key_fields, mode, policy) in &self.targets {
                let key = codec.row_key_at(&row, key_fields)?;
                let check = || self.runtime.budget.check_deadline();
                match self.runtime.engine.lock_row(&key, *mode, *policy, &check) {
                    Ok(true) => {}
                    Ok(false) => {
                        // Release any earlier-table locks taken for this skipped joined row.
                        self.runtime.engine.release_locks_after(marker);
                        continue 'rows;
                    }
                    Err(error) => {
                        self.runtime.engine.release_locks_after(marker);
                        return Err(error);
                    }
                }
            }
            return Ok(Some(row));
        }
        Ok(None)
    }
}

struct FilterOperator<'a> {
    input: Box<dyn Operator + 'a>,
    condition: &'a Expr,
    runtime: &'a Runtime<'a>,
    /// The condition compiled once, when the compiler accepts it. Every row
    /// of the filter then runs the program rather than walking the tree.
    program: Option<crate::compile::Program>,
}

impl Operator for FilterOperator<'_> {
    fn next(&mut self) -> SpydResult<Option<Row>> {
        Ok(self.next_batch(1)?.and_then(|mut rows| rows.pop()))
    }

    fn next_batch(&mut self, limit: usize) -> SpydResult<Option<Vec<Row>>> {
        loop {
            let Some(rows) = self.input.next_batch(limit.max(1))? else {
                return Ok(None);
            };
            let mut out = Vec::with_capacity(rows.len());
            for row in rows {
                let holds = match &self.program {
                    Some(program) => program.holds(&row, &self.runtime.context)?,
                    None => self.condition.holds(&row, &self.runtime.context)?,
                };
                if holds {
                    out.push(row);
                }
            }
            if !out.is_empty() {
                return Ok(Some(out));
            }
        }
    }
}

fn expr_references_columns(expr: &Expr) -> bool {
    let mut cols = Vec::new();
    expr.columns(&mut cols);
    !cols.is_empty()
}

fn graph_reader<'a>(
    runtime: &'a Runtime<'a>,
    collection: Arc<CollectionSchema>,
    index: &'a IndexSchema,
) -> (RowCodec, crate::graph_index::PersistentGraphReader<'a>) {
    let codec = RowCodec::new(collection)
        .with_keyring(runtime.keyring.clone())
        .with_tenant(runtime.tenant);
    // Construct reader directly from store + codec prefix + index.
    let reader = crate::graph_index::PersistentGraphReader::new(runtime.engine, &codec, index);
    (codec, reader)
}

type GraphEdgesWithNodes = (
    Vec<crate::ml::Edge>,
    std::collections::BTreeMap<Vec<u8>, Value>,
);

fn collect_edge_values(
    edges_op: &mut dyn Operator,
    from: usize,
    to: usize,
    weight: Option<usize>,
    graph_index: Option<&(Arc<CollectionSchema>, IndexSchema)>,
    runtime: &Runtime<'_>,
) -> SpydResult<GraphEdgesWithNodes> {
    let edges = if let Some((collection, index)) = graph_index {
        let (_codec, reader) = graph_reader(runtime, Arc::clone(collection), index);
        reader.scan_all_edges(runtime.budget)?
    } else {
        let mut out: Vec<crate::ml::Edge> = Vec::new();
        while let Some(row) = edges_op.next()? {
            runtime.budget.check_deadline()?;
            let (Some(f), Some(t)) = (row.get(from), row.get(to)) else {
                continue;
            };
            if matches!(f, Value::Null) || matches!(t, Value::Null) {
                continue;
            }
            let w = match weight {
                Some(position) => match row.get(position) {
                    Some(Value::Null) | None => 1.0,
                    Some(v) => crate::ml::weight_of(v)?,
                },
                None => 1.0,
            };
            out.push(crate::ml::Edge {
                from: f.clone(),
                to: t.clone(),
                weight: w,
            });
        }
        out
    };
    let mut node_values: std::collections::BTreeMap<Vec<u8>, Value> =
        std::collections::BTreeMap::new();
    for edge in &edges {
        let fk = crate::ml::key_of(&edge.from)?;
        node_values.entry(fk).or_insert_with(|| edge.from.clone());
        let tk = crate::ml::key_of(&edge.to)?;
        node_values.entry(tk).or_insert_with(|| edge.to.clone());
    }
    Ok((edges, node_values))
}

fn collect_start_values(
    start_expr: Option<&Expr>,
    input: &mut dyn Operator,
    default_col: usize,
    node_type: &DataType,
    runtime: &Runtime<'_>,
) -> SpydResult<Vec<Value>> {
    let mut seen: std::collections::BTreeSet<Vec<u8>> = std::collections::BTreeSet::new();
    let mut starts = Vec::new();
    if let Some(expr) = start_expr
        && !expr_references_columns(expr)
    {
        let raw = expr.eval(&[], &runtime.context)?;
        if !matches!(raw, Value::Null) {
            let coerced = coerce(&raw, node_type)?;
            let key = crate::ml::key_of(&coerced)?;
            if seen.insert(key) {
                starts.push(coerced);
            }
        }
        return Ok(starts);
    }
    while let Some(row) = input.next()? {
        runtime.budget.check_deadline()?;
        let raw = match start_expr {
            Some(expr) => expr.eval(&row, &runtime.context)?,
            None => row.get(default_col).cloned().unwrap_or(Value::Null),
        };
        if matches!(raw, Value::Null) {
            continue;
        }
        let coerced = coerce(&raw, node_type)?;
        let key = crate::ml::key_of(&coerced)?;
        if seen.insert(key) {
            starts.push(coerced);
        }
    }
    Ok(starts)
}

/// A walk over the graph that a relation of edges describes.
///
/// When an unobstructed `IndexKind::Graph` covers `(from, to[, weight])`,
/// reads incident edges directly via `PersistentGraphReader` in `O(visited edges)`.
/// Otherwise falls back cleanly to building `GraphIndex` over `edges`.
struct WalkOperator<'a> {
    input: Box<dyn Operator + 'a>,
    edges: Box<dyn Operator + 'a>,
    from: usize,
    to: usize,
    weight: Option<usize>,
    direction: crate::ml::GraphDirection,
    start: Option<&'a Expr>,
    hops: &'a Expr,
    graph_index: Option<(Arc<CollectionSchema>, IndexSchema)>,
    node_type: DataType,
    runtime: &'a Runtime<'a>,
    initialized: bool,
    pending: VecDeque<Row>,
}

impl<'a> WalkOperator<'a> {
    fn build(&mut self) -> SpydResult<()> {
        if self.initialized {
            return Ok(());
        }
        self.initialized = true;
        let hops = crate::exec::count_of(self.hops, self.runtime, "walk")?;
        let starts = collect_start_values(
            self.start,
            self.input.as_mut(),
            self.from,
            &self.node_type,
            self.runtime,
        )?;
        if starts.is_empty() {
            return Ok(());
        }
        if let Some((collection, index)) = &self.graph_index {
            let (_codec, reader) = graph_reader(self.runtime, Arc::clone(collection), index);
            for start in starts {
                for (node, depth) in reader.reachable_values(
                    &start,
                    hops,
                    self.direction,
                    self.runtime.graph_limits,
                    self.runtime.budget,
                )? {
                    self.pending.push_back(vec![node, Value::U64(depth as u64)]);
                }
            }
        } else {
            let (edges, _) = collect_edge_values(
                self.edges.as_mut(),
                self.from,
                self.to,
                self.weight,
                None,
                self.runtime,
            )?;
            let index = crate::graph_index::GraphIndex::build(&edges, 0)?;
            for start in starts {
                for (node, depth) in index.reachable_values_with(
                    &start,
                    hops,
                    self.direction,
                    self.runtime.graph_limits,
                )? {
                    self.pending.push_back(vec![node, Value::U64(depth as u64)]);
                }
            }
        }
        Ok(())
    }
}

impl Operator for WalkOperator<'_> {
    fn next(&mut self) -> SpydResult<Option<Row>> {
        if !self.initialized {
            self.build()?;
        }
        Ok(self.pending.pop_front())
    }
}

/// Unified graph algorithms operator (`shortest_path`, `graph_degree`, `pagerank`,
/// `components`, `strongly_connected_components`, `graph_communities`,
/// `graph_betweenness`, `graph_closeness`, `graph_triangles`).
struct GraphAlgoOperator<'a> {
    input: Box<dyn Operator + 'a>,
    edges: Box<dyn Operator + 'a>,
    from: usize,
    to: usize,
    algo: &'a crate::plan::BoundGraphAlgo,
    graph_index: Option<(Arc<CollectionSchema>, IndexSchema)>,
    node_type: DataType,
    runtime: &'a Runtime<'a>,
    initialized: bool,
    pending: VecDeque<Row>,
}

impl<'a> GraphAlgoOperator<'a> {
    fn build(&mut self) -> SpydResult<()> {
        use crate::plan::BoundGraphAlgo;
        if self.initialized {
            return Ok(());
        }
        self.initialized = true;
        match self.algo {
            BoundGraphAlgo::ShortestPath {
                direction,
                start,
                target,
                max_hops,
                weight,
            } => {
                let hops_limit = match max_hops {
                    Some(expr) => crate::exec::count_of(expr, self.runtime, "shortest_path")?,
                    None => self.runtime.graph_limits.max_hops,
                };
                // Pair starts and targets cleanly (constant or per-input row).
                let pairs: Vec<(Value, Value)> =
                    if start.as_ref().is_none_or(|e| !expr_references_columns(e))
                        && !expr_references_columns(target)
                        && let Some(start_expr) = start.as_ref()
                    {
                        let s_raw = start_expr.eval(&[], &self.runtime.context)?;
                        let t_raw = target.eval(&[], &self.runtime.context)?;
                        if matches!(s_raw, Value::Null) || matches!(t_raw, Value::Null) {
                            Vec::new()
                        } else {
                            vec![(
                                coerce(&s_raw, &self.node_type)?,
                                coerce(&t_raw, &self.node_type)?,
                            )]
                        }
                    } else {
                        let mut out = Vec::new();
                        let mut seen = std::collections::BTreeSet::new();
                        while let Some(row) = self.input.next()? {
                            self.runtime.budget.check_deadline()?;
                            let s_raw = match start {
                                Some(e) => e.eval(&row, &self.runtime.context)?,
                                None => row.get(self.from).cloned().unwrap_or(Value::Null),
                            };
                            let t_raw = target.eval(&row, &self.runtime.context)?;
                            if matches!(s_raw, Value::Null) || matches!(t_raw, Value::Null) {
                                continue;
                            }
                            let s_val = coerce(&s_raw, &self.node_type)?;
                            let t_val = coerce(&t_raw, &self.node_type)?;
                            let key = (crate::ml::key_of(&s_val)?, crate::ml::key_of(&t_val)?);
                            if seen.insert(key) {
                                out.push((s_val, t_val));
                            }
                        }
                        out
                    };
                if pairs.is_empty() {
                    return Ok(());
                }
                if let Some((collection, index)) = &self.graph_index {
                    let (_codec, reader) =
                        graph_reader(self.runtime, Arc::clone(collection), index);
                    for (s, t) in pairs {
                        if let Some((path, cost)) = reader.shortest_path_values(
                            &s,
                            &t,
                            hops_limit,
                            *direction,
                            self.runtime.graph_limits,
                            self.runtime.budget,
                        )? {
                            let hop_count = path.len().saturating_sub(1) as u64;
                            self.pending.push_back(vec![
                                s,
                                t,
                                Value::Array(path.into()),
                                Value::F64(cost),
                                Value::U64(hop_count),
                            ]);
                        }
                    }
                } else {
                    let (edges, _) = collect_edge_values(
                        self.edges.as_mut(),
                        self.from,
                        self.to,
                        *weight,
                        None,
                        self.runtime,
                    )?;
                    let index = crate::graph_index::GraphIndex::build(&edges, 0)?;
                    for (s, t) in pairs {
                        if let Some((path, cost)) = index.shortest_path_values_with(
                            &s,
                            &t,
                            hops_limit,
                            *direction,
                            self.runtime.graph_limits,
                        )? {
                            let hop_count = path.len().saturating_sub(1) as u64;
                            self.pending.push_back(vec![
                                s,
                                t,
                                Value::Array(path.into()),
                                Value::F64(cost),
                                Value::U64(hop_count),
                            ]);
                        }
                    }
                }
            }
            BoundGraphAlgo::Degree { node } => {
                if let Some(expr) = node {
                    let targets = collect_start_values(
                        Some(expr),
                        self.input.as_mut(),
                        self.from,
                        &self.node_type,
                        self.runtime,
                    )?;
                    if targets.is_empty() {
                        return Ok(());
                    }
                    if let Some((collection, index)) = &self.graph_index {
                        let (_codec, reader) =
                            graph_reader(self.runtime, Arc::clone(collection), index);
                        for v in targets {
                            let (inc, out, total) =
                                reader.degree_breakdown(&v, self.runtime.budget)?;
                            self.pending.push_back(vec![
                                v,
                                Value::U64(inc as u64),
                                Value::U64(out as u64),
                                Value::U64(total as u64),
                            ]);
                        }
                    } else {
                        let (edges, _) = collect_edge_values(
                            self.edges.as_mut(),
                            self.from,
                            self.to,
                            None,
                            None,
                            self.runtime,
                        )?;
                        let index = crate::graph_index::GraphIndex::build(&edges, 0)?;
                        for v in targets {
                            let (inc, out, total) = index.degree_breakdown(&v)?;
                            self.pending.push_back(vec![
                                v,
                                Value::U64(inc as u64),
                                Value::U64(out as u64),
                                Value::U64(total as u64),
                            ]);
                        }
                    }
                } else {
                    let (edges, node_values) = collect_edge_values(
                        self.edges.as_mut(),
                        self.from,
                        self.to,
                        None,
                        self.graph_index.as_ref(),
                        self.runtime,
                    )?;
                    let graph = crate::ml::Graph::from_edges(edges)?;
                    for (key, inc, out, total) in graph.all_degrees() {
                        let node_val = node_values.get(&key).cloned().unwrap_or(Value::Null);
                        self.pending.push_back(vec![
                            node_val,
                            Value::U64(inc as u64),
                            Value::U64(out as u64),
                            Value::U64(total as u64),
                        ]);
                    }
                }
            }
            BoundGraphAlgo::PageRank {
                damping,
                tolerance,
                iterations,
            } => {
                let d = match damping {
                    Some(e) => crate::ml::weight_of(&e.eval(&[], &self.runtime.context)?)?,
                    None => 0.85,
                };
                let tol = match tolerance {
                    Some(e) => crate::ml::weight_of(&e.eval(&[], &self.runtime.context)?)?,
                    None => 1e-6,
                };
                let iters = match iterations {
                    Some(e) => count_of(e, self.runtime, "pagerank")?,
                    None => 100,
                };
                let (edges, node_values) = collect_edge_values(
                    self.edges.as_mut(),
                    self.from,
                    self.to,
                    None,
                    self.graph_index.as_ref(),
                    self.runtime,
                )?;
                let graph = crate::ml::Graph::from_edges(edges)?;
                for (key, rank) in graph.pagerank(d, tol, iters)? {
                    let val = node_values.get(&key).cloned().unwrap_or(Value::Null);
                    self.pending.push_back(vec![val, Value::F64(rank)]);
                }
            }
            BoundGraphAlgo::Components | BoundGraphAlgo::StronglyConnectedComponents => {
                let (edges, node_values) = collect_edge_values(
                    self.edges.as_mut(),
                    self.from,
                    self.to,
                    None,
                    self.graph_index.as_ref(),
                    self.runtime,
                )?;
                let graph = crate::ml::Graph::from_edges(edges)?;
                let groups = if matches!(self.algo, BoundGraphAlgo::Components) {
                    graph.components()
                } else {
                    graph.strongly_connected_components()
                };
                let mut rows: Vec<(Vec<u8>, u64)> = Vec::new();
                for (cid, members) in groups.into_iter().enumerate() {
                    for key in members {
                        rows.push((key, cid as u64));
                    }
                }
                rows.sort_by(|a, b| a.0.cmp(&b.0));
                for (key, cid) in rows {
                    let val = node_values.get(&key).cloned().unwrap_or(Value::Null);
                    self.pending.push_back(vec![val, Value::U64(cid)]);
                }
            }
            BoundGraphAlgo::Communities { iterations } => {
                let iters = match iterations {
                    Some(e) => count_of(e, self.runtime, "graph_communities")?,
                    None => 50,
                };
                let (edges, node_values) = collect_edge_values(
                    self.edges.as_mut(),
                    self.from,
                    self.to,
                    None,
                    self.graph_index.as_ref(),
                    self.runtime,
                )?;
                let graph = crate::ml::Graph::from_edges(edges)?;
                let groups = graph.communities(iters)?;
                let mut rows: Vec<(Vec<u8>, u64)> = Vec::new();
                for (cid, members) in groups.into_iter().enumerate() {
                    for key in members {
                        rows.push((key, cid as u64));
                    }
                }
                rows.sort_by(|a, b| a.0.cmp(&b.0));
                for (key, cid) in rows {
                    let val = node_values.get(&key).cloned().unwrap_or(Value::Null);
                    self.pending.push_back(vec![val, Value::U64(cid)]);
                }
            }
            BoundGraphAlgo::Betweenness { normalized } => {
                let is_norm = match normalized {
                    Some(e) => matches!(e.eval(&[], &self.runtime.context)?, Value::Bool(true)),
                    None => true,
                };
                let (edges, node_values) = collect_edge_values(
                    self.edges.as_mut(),
                    self.from,
                    self.to,
                    None,
                    self.graph_index.as_ref(),
                    self.runtime,
                )?;
                let graph = crate::ml::Graph::from_edges(edges)?;
                let scores = if is_norm {
                    graph.betweenness_normalized()
                } else {
                    graph.betweenness()
                };
                for (key, score) in scores {
                    let val = node_values.get(&key).cloned().unwrap_or(Value::Null);
                    self.pending.push_back(vec![val, Value::F64(score)]);
                }
            }
            BoundGraphAlgo::Closeness => {
                let (edges, node_values) = collect_edge_values(
                    self.edges.as_mut(),
                    self.from,
                    self.to,
                    None,
                    self.graph_index.as_ref(),
                    self.runtime,
                )?;
                let graph = crate::ml::Graph::from_edges(edges)?;
                for (key, score) in graph.closeness() {
                    let val = node_values.get(&key).cloned().unwrap_or(Value::Null);
                    self.pending.push_back(vec![val, Value::F64(score)]);
                }
            }
            BoundGraphAlgo::Triangles => {
                let (edges, node_values) = collect_edge_values(
                    self.edges.as_mut(),
                    self.from,
                    self.to,
                    None,
                    self.graph_index.as_ref(),
                    self.runtime,
                )?;
                let graph = crate::ml::Graph::from_edges(edges)?;
                for (key, tris) in graph.node_triangles() {
                    let val = node_values.get(&key).cloned().unwrap_or(Value::Null);
                    self.pending.push_back(vec![val, Value::U64(tris as u64)]);
                }
            }
        }
        Ok(())
    }
}

impl Operator for GraphAlgoOperator<'_> {
    fn next(&mut self) -> SpydResult<Option<Row>> {
        if !self.initialized {
            self.build()?;
        }
        Ok(self.pending.pop_front())
    }
}

struct UnnestOperator<'a> {
    input: Box<dyn Operator + 'a>,
    expression: &'a Expr,
    runtime: &'a Runtime<'a>,
    pending: VecDeque<Row>,
}

impl Operator for UnnestOperator<'_> {
    fn next(&mut self) -> SpydResult<Option<Row>> {
        loop {
            if let Some(row) = self.pending.pop_front() {
                return Ok(Some(row));
            }
            let Some(row) = self.input.next()? else {
                return Ok(None);
            };
            let value = self.expression.eval(&row, &self.runtime.context)?;
            if let Value::Array(items) = value {
                for item in items.iter() {
                    let mut out = row.clone();
                    out.push(item.clone());
                    self.pending.push_back(out);
                }
            }
        }
    }
}

struct ProjectOperator<'a> {
    input: Box<dyn Operator + 'a>,
    expressions: &'a [Expr],
    runtime: &'a Runtime<'a>,
}

impl Operator for ProjectOperator<'_> {
    fn next(&mut self) -> SpydResult<Option<Row>> {
        Ok(self.next_batch(1)?.and_then(|mut rows| rows.pop()))
    }

    fn next_batch(&mut self, limit: usize) -> SpydResult<Option<Vec<Row>>> {
        let Some(rows) = self.input.next_batch(limit.max(1))? else {
            return Ok(None);
        };
        // A projection whose every expression is a plain column reference — the
        // shape `pick id, bucket` makes — reads each value by position instead
        // of walking the expression tree. That arm is a clone either way, but
        // the tree walk evaluates a match per cell and the compiler cannot see
        // through it; on 200 000 rows it was 2.6x the cost of scanning all six
        // columns, because the projection runs on the emitting thread after the
        // workers are done.
        let positions: Option<Vec<usize>> = self
            .expressions
            .iter()
            .map(|expression| match expression {
                Expr::Column { position, .. } => Some(*position),
                _ => None,
            })
            .collect();
        let mut out = Vec::with_capacity(rows.len());
        if let Some(positions) = positions {
            // The common shape — `pick a, b` over a scan — selects an
            // increasing subset of the row it already has. That needs no second
            // allocation: the selected values are moved down and the row is
            // truncated. Building a fresh `Vec` per row instead was the
            // difference between one column costing 21 ms and all six costing
            // 16, because every row paid a heap allocation for a width it
            // already held.
            let increasing = positions.windows(2).all(|pair| pair[0] < pair[1]);
            for mut row in rows {
                if increasing && positions.iter().all(|position| *position < row.len()) {
                    for (target, source) in positions.iter().enumerate() {
                        if target != *source {
                            // `Value` is not `Copy`, so this is a move through
                            // `std::mem::replace`; the slot it leaves behind is
                            // dropped when the row is truncated.
                            let taken = std::mem::replace(&mut row[*source], Value::Null);
                            row[target] = taken;
                        }
                    }
                    row.truncate(positions.len());
                    out.push(row);
                    continue;
                }
                let mut projected = Vec::with_capacity(positions.len());
                for position in &positions {
                    projected.push(row.get(*position).cloned().ok_or_else(|| {
                        SpydError::Internal(format!("the row has no column {position}"))
                    })?);
                }
                out.push(projected);
            }
            return Ok((!out.is_empty()).then_some(out));
        }
        for row in rows {
            let mut projected = Vec::with_capacity(self.expressions.len());
            for expression in self.expressions {
                projected.push(expression.eval(&row, &self.runtime.context)?);
            }
            out.push(projected);
        }
        Ok((!out.is_empty()).then_some(out))
    }
}

struct SortOperator<'a> {
    input: Option<Box<dyn Operator + 'a>>,
    keys: &'a [SortKey],
    limit: Option<usize>,
    runtime: &'a Runtime<'a>,
    sorted: VecDeque<Row>,
    runs: Vec<Run>,
    spill: Option<SpillArea>,
    initialized: bool,
    emitted: usize,
    held: usize,
}

/// One row that a bounded sort keeps, with the input position that breaks a
/// tie between equal keys so the output stays stable.
struct KeptRow {
    keys: Vec<Value>,
    row: Row,
    position: u64,
    size: usize,
}

/// A max-heap over the worst row that a bounded sort still keeps.
struct KeptHeap<'k> {
    keys: &'k [SortKey],
    entries: Vec<KeptRow>,
    capacity: usize,
}

impl KeptHeap<'_> {
    fn worse(&self, a: usize, b: usize) -> bool {
        let (a, b) = (&self.entries[a], &self.entries[b]);
        match compare_keys(self.keys, &a.keys, &b.keys) {
            std::cmp::Ordering::Greater => true,
            std::cmp::Ordering::Less => false,
            std::cmp::Ordering::Equal => a.position > b.position,
        }
    }

    fn sift_up(&mut self, mut index: usize) {
        while index > 0 {
            let parent = (index - 1) / 2;
            if !self.worse(index, parent) {
                break;
            }
            self.entries.swap(index, parent);
            index = parent;
        }
    }

    fn sift_down(&mut self, mut index: usize) {
        loop {
            let left = index * 2 + 1;
            if left >= self.entries.len() {
                break;
            }
            let right = left + 1;
            let worst = if right < self.entries.len() && self.worse(right, left) {
                right
            } else {
                left
            };
            if !self.worse(worst, index) {
                break;
            }
            self.entries.swap(worst, index);
            index = worst;
        }
    }

    fn push(&mut self, entry: KeptRow) {
        self.entries.push(entry);
        let last = self.entries.len() - 1;
        self.sift_up(last);
    }

    fn pop(&mut self) -> Option<KeptRow> {
        let last = self.entries.len().checked_sub(1)?;
        self.entries.swap(0, last);
        let entry = self.entries.pop();
        if !self.entries.is_empty() {
            self.sift_down(0);
        }
        entry
    }

    fn into_sorted(mut self) -> Vec<KeptRow> {
        let mut out = Vec::with_capacity(self.entries.len());
        while let Some(entry) = self.pop() {
            out.push(entry);
        }
        out.reverse();
        out
    }
}

/// Order two rows by their sort keys, computed in advance.
pub fn compare_keys(keys: &[SortKey], a: &[Value], b: &[Value]) -> std::cmp::Ordering {
    for (key, (x, y)) in keys.iter().zip(a.iter().zip(b)) {
        let order = match (x, y) {
            (Value::Null, Value::Null) => std::cmp::Ordering::Equal,
            (Value::Null, _) => {
                if key.nulls_first {
                    std::cmp::Ordering::Less
                } else {
                    std::cmp::Ordering::Greater
                }
            }
            (_, Value::Null) => {
                if key.nulls_first {
                    std::cmp::Ordering::Greater
                } else {
                    std::cmp::Ordering::Less
                }
            }
            _ => {
                let order = sort_order_with(key.collation, x, y);
                if key.descending {
                    order.reverse()
                } else {
                    order
                }
            }
        };
        if order != std::cmp::Ordering::Equal {
            return order;
        }
    }
    std::cmp::Ordering::Equal
}

impl SortOperator<'_> {
    fn sort(&mut self) -> SpydResult<()> {
        if self.initialized {
            return Ok(());
        }
        self.initialized = true;
        let Some(mut input) = self.input.take() else {
            return Ok(());
        };
        if let Some(limit) = self.limit {
            return self.sort_bounded(limit, input);
        }
        let mut entries: Vec<(Row, Row)> = Vec::new();
        while let Some(row) = input.next()? {
            let mut keys = Vec::with_capacity(self.keys.len());
            for key in self.keys {
                keys.push(key.expr.eval(&row, &self.runtime.context)?);
            }
            let size = row_size(&keys) + row_size(&row);
            if let Err(error) = self.runtime.budget.take(size) {
                if entries.is_empty() {
                    return Err(error);
                }
                if !matches!(
                    &error,
                    SpydError::Query(QueryError::ResourceBudgetExceeded(_))
                ) {
                    return Err(error);
                }
                self.spill_entries(&mut entries)?;
                self.runtime.budget.take(size)?;
            }
            self.held += size;
            entries.push((keys, row));
        }
        if !self.runs.is_empty() {
            if !entries.is_empty() {
                self.spill_entries(&mut entries)?;
            }
            return Ok(());
        }
        entries.sort_by(|a, b| compare_keys(self.keys, &a.0, &b.0));
        if let Some(limit) = self.limit {
            for (keys, row) in entries.drain(limit.min(entries.len())..) {
                let size = row_size(&keys) + row_size(&row);
                self.runtime.budget.give_back(size);
                self.held -= size;
            }
        }
        // The sort keys are no longer needed after the comparison. Release
        // their budget now so that a result set can be collected while the
        // sorted rows are still being returned.
        for (keys, _) in &entries {
            let size = row_size(keys);
            self.runtime.budget.give_back(size);
            self.held -= size;
        }
        self.sorted = entries.into_iter().map(|(_, row)| row).collect();
        Ok(())
    }

    /// Sort while keeping only the rows that the limit can let through.
    ///
    /// A row that no longer fits the top of the order is dropped before it is
    /// charged to the query, so the memory of the operator is bounded by the
    /// number of rows that the caller asked for, not by the size of the input.
    fn sort_bounded(&mut self, limit: usize, mut input: Box<dyn Operator + '_>) -> SpydResult<()> {
        if limit == 0 {
            return Ok(());
        }
        let mut heap = KeptHeap {
            keys: self.keys,
            entries: Vec::new(),
            capacity: limit,
        };
        let mut position: u64 = 0;
        while let Some(row) = input.next()? {
            let mut keys = Vec::with_capacity(self.keys.len());
            for key in self.keys {
                keys.push(key.expr.eval(&row, &self.runtime.context)?);
            }
            let candidate = KeptRow {
                keys,
                row,
                position,
                size: 0,
            };
            position += 1;
            if heap.entries.len() == heap.capacity {
                let worst = heap.entries.first().expect("a full heap holds an entry");
                if compare_keys(self.keys, &candidate.keys, &worst.keys) != std::cmp::Ordering::Less
                {
                    continue;
                }
                let worst = heap.pop().expect("a full heap holds an entry");
                self.runtime.budget.give_back(worst.size);
                self.held = self.held.saturating_sub(worst.size);
            }
            let size = row_size(&candidate.keys) + row_size(&candidate.row);
            self.runtime.budget.take(size)?;
            self.held += size;
            heap.push(KeptRow { size, ..candidate });
        }
        let mut kept = heap.into_sorted();
        for entry in &kept {
            let keys = row_size(&entry.keys);
            self.runtime.budget.give_back(keys);
            self.held = self.held.saturating_sub(keys);
        }
        self.sorted = kept.drain(..).map(|entry| entry.row).collect();
        Ok(())
    }

    fn spill_entries(&mut self, entries: &mut Vec<(Row, Row)>) -> SpydResult<()> {
        entries.sort_by(|a, b| compare_keys(self.keys, &a.0, &b.0));
        if self.spill.is_none() {
            self.spill = Some(SpillArea::new()?);
        }
        let area = self.spill.as_mut().expect("the spill area was created");
        let (path, mut writer) = area.writer()?;
        for (keys, row) in entries.drain(..) {
            let size = row_size(&keys) + row_size(&row);
            let body = serde_json::to_vec(&RunRecord { keys, row }).map_err(|error| {
                SpydError::Internal(format!("a sort spill record cannot be encoded: {error}"))
            })?;
            writer
                .write_all(&(body.len() as u32).to_le_bytes())
                .and_then(|()| writer.write_all(&body))
                .map_err(SpydError::Io)?;
            self.runtime.budget.give_back(size);
            self.held -= size;
        }
        writer.flush().map_err(SpydError::Io)?;
        drop(writer);
        self.runs.push(Run::open(&path)?);
        Ok(())
    }

    fn next_merge(&mut self) -> SpydResult<Option<Row>> {
        let mut best: Option<usize> = None;
        for (index, run) in self.runs.iter().enumerate() {
            let Some(record) = &run.current else {
                continue;
            };
            match best {
                None => best = Some(index),
                Some(chosen) => {
                    let chosen_record = self.runs[chosen]
                        .current
                        .as_ref()
                        .expect("the chosen run has a record");
                    if compare_keys(self.keys, &record.keys, &chosen_record.keys)
                        == std::cmp::Ordering::Less
                    {
                        best = Some(index);
                    }
                }
            }
        }
        let Some(index) = best else {
            return Ok(None);
        };
        let record = self.runs[index]
            .current
            .take()
            .expect("the chosen run has a record");
        self.runs[index].advance()?;
        Ok(Some(record.row))
    }
}

impl Operator for SortOperator<'_> {
    fn next(&mut self) -> SpydResult<Option<Row>> {
        self.sort()?;
        if self.limit.is_some_and(|limit| self.emitted >= limit) {
            return Ok(None);
        }
        if let Some(row) = self.sorted.pop_front() {
            self.emitted += 1;
            let size = row_size(&row);
            self.runtime.budget.give_back(size);
            self.held = self.held.saturating_sub(size);
            return Ok(Some(row));
        }
        if let Some(row) = self.next_merge()? {
            self.emitted += 1;
            return Ok(Some(row));
        }
        Ok(None)
    }
}

impl Drop for SortOperator<'_> {
    fn drop(&mut self) {
        self.runtime.budget.give_back(self.held);
    }
}

struct LimitOperator<'a> {
    input: Box<dyn Operator + 'a>,
    skip: usize,
    take: Option<usize>,
}

impl Operator for LimitOperator<'_> {
    fn next(&mut self) -> SpydResult<Option<Row>> {
        if self.take == Some(0) {
            return Ok(None);
        }
        while self.skip > 0 {
            if self.input.next()?.is_none() {
                return Ok(None);
            }
            self.skip -= 1;
        }
        let row = self.input.next()?;
        if row.is_some()
            && let Some(take) = &mut self.take
        {
            *take -= 1;
        }
        Ok(row)
    }
}

struct DistinctOperator<'a> {
    input: Box<dyn Operator + 'a>,
    /// The collation of every column of the row, so that two rows that differ
    /// only in the case of a nocase column are one row.
    collations: Vec<Collation>,
    seen: HashSet<Vec<u8>>,
    runtime: &'a Runtime<'a>,
    held: usize,
}

impl Operator for DistinctOperator<'_> {
    fn next(&mut self) -> SpydResult<Option<Row>> {
        while let Some(row) = self.input.next()? {
            let key = row_key(row.as_slice(), &self.collations);
            if !self.seen.contains(&key) {
                let size = key.len() + 48;
                self.runtime.budget.take(size)?;
                self.held += size;
                self.seen.insert(key);
                return Ok(Some(row));
            }
        }
        Ok(None)
    }
}

impl Drop for DistinctOperator<'_> {
    fn drop(&mut self) {
        self.runtime.budget.give_back(self.held);
    }
}

/// Whether a distinct over `scan` can compare the decoded columns instead of
/// the rows that the scan produces.
///
/// The row distinct compares the row that the scan accepted. A mask replaces a
/// value, a row policy hides a row, an audit rule counts it, and a filter or an
/// index access path decides which physical rows are read at all; a scan that
/// decodes only some of its columns hands the rest on as null. A key built from
/// the decoded columns would disagree with that row in every one of those
/// shapes, so each of them keeps the row distinct.
fn columnar_distinct_scan(scan: &Scan, vectorized: bool) -> bool {
    vectorized
        && scan.collection.can_scan_segments()
        && matches!(scan.access, Access::Full)
        && scan.filter.is_none()
        && scan.security_filter.is_none()
        && scan.masks.is_empty()
        && scan.audit_rules.is_empty()
        && scan.collection.downsample.is_empty()
        && scan.hint_index.is_none()
        && scan.materialized.is_none()
        && scan.needed.iter().all(|needed| *needed)
}

/// A distinct over the whole rows of a full columnar scan.
///
/// It reads one segment at a time and builds the key of a row straight from the
/// decoded columns, with the same encoding that the row distinct uses, so every
/// value type and every column collation answers exactly as it does there. The
/// `(segment, ordinal)` positions that a live row pointer still names come from
/// one pass over the pointer entries instead of one row lookup per physical
/// row, so a row costs one key instead of a key, a lookup, and the row that the
/// generic scan would hand on. [`columnar_distinct_scan`] decides the shape; a
/// row that repeats one already delivered is never materialised.
struct ColumnarDistinctOperator<'a> {
    runtime: &'a Runtime<'a>,
    codec: RowCodec,
    /// The collation of every column of the row, read from the plan exactly as
    /// the row distinct reads it.
    collations: Vec<Collation>,
    /// The positions that a live row pointer names, built when the operator is
    /// first pulled, or `None` until then.
    visible: Option<PointerMap>,
    /// The segment keys of the batch that is being read.
    segments: VecDeque<Vec<u8>>,
    /// Where the segment scan resumes; `None` when every segment was read.
    segment_next: Option<Vec<u8>>,
    segment_end: Option<Vec<u8>>,
    /// The segment being read, with the ordinal of its next row.
    current: Option<(u64, columnar::DecodedSegment, usize)>,
    /// The keys of the rows that were already delivered.
    seen: HashSet<Vec<u8>>,
    held: usize,
}

impl<'a> ColumnarDistinctOperator<'a> {
    fn try_open(input: &'a Plan, runtime: &'a Runtime<'a>) -> SpydResult<Option<Self>> {
        let Plan::Scan(scan) = input else {
            return Ok(None);
        };
        if !columnar_distinct_scan(scan, runtime.columnar_vectorized) {
            return Ok(None);
        }
        let codec = RowCodec::new(Arc::clone(&scan.collection))
            .with_keyring(runtime.keyring.clone())
            .with_tenant(runtime.tenant);
        if codec.columnar_layout().fields.len() != scan.columns.len() {
            return Ok(None);
        }
        let prefix = columnar::collection_prefix(codec.tenant(), scan.collection.id);
        let end = prefix_end(&prefix);
        Ok(Some(ColumnarDistinctOperator {
            runtime,
            codec,
            collations: input
                .columns()
                .iter()
                .map(|column| column.collation)
                .collect(),
            visible: None,
            segments: VecDeque::new(),
            segment_next: Some(prefix),
            segment_end: end,
            current: None,
            seen: HashSet::new(),
            held: 0,
        }))
    }

    /// Load the next segment that the store still holds. A key whose value a
    /// concurrent write removed is skipped, exactly as a segment scan skips it.
    fn load_segment(&mut self) -> SpydResult<bool> {
        while self.current.is_none() {
            let Some(key) = self.segments.pop_front() else {
                let Some(start) = self.segment_next.take() else {
                    return Ok(false);
                };
                let batch = self.runtime.engine.scan_keys_batch(
                    &start,
                    self.segment_end.as_deref(),
                    SEGMENT_BATCH,
                )?;
                self.segment_next = batch.resume;
                self.segments.extend(batch.keys);
                continue;
            };
            self.runtime.budget.check_deadline()?;
            let segment = columnar::segment_number(&key)?;
            let Some(value) = self.runtime.engine.get(&key)? else {
                continue;
            };
            let layout = self.codec.columnar_layout();
            let decoded = columnar::decode_batch(&layout, &value)?;
            self.current = Some((segment, decoded, 0));
        }
        Ok(true)
    }

    /// The next row of the segment being read that a pointer still names.
    fn next_live_row(&mut self) -> Option<Row> {
        let visible = self.visible.as_ref()?;
        let (segment, decoded, ordinal) = self.current.as_mut()?;
        while *ordinal < decoded.row_count {
            let position = *ordinal;
            *ordinal += 1;
            if pointer_live(visible, *segment, position as u32) {
                return Some(decoded.row(position));
            }
        }
        None
    }
}

impl Operator for ColumnarDistinctOperator<'_> {
    fn next(&mut self) -> SpydResult<Option<Row>> {
        if self.visible.is_none() {
            self.visible = Some(pointer_map(&self.codec, self.runtime.engine)?);
        }
        loop {
            self.runtime.budget.check_deadline()?;
            let Some(row) = self.next_live_row() else {
                self.current = None;
                if !self.load_segment()? {
                    return Ok(None);
                }
                continue;
            };
            let key = row_key(&row, &self.collations);
            if self.seen.contains(&key) {
                continue;
            }
            // A key is held until the statement ends, and the row distinct
            // charges it exactly this much, so both paths answer a statement
            // that outgrows the budget with the same refusal.
            let size = key.len() + 48;
            self.runtime.budget.take(size)?;
            self.held += size;
            self.seen.insert(key);
            return Ok(Some(row));
        }
    }
}

impl Drop for ColumnarDistinctOperator<'_> {
    fn drop(&mut self) {
        self.runtime.budget.give_back(self.held);
    }
}

struct CountOperator<'a> {
    input: Option<Box<dyn Operator + 'a>>,
}

impl Operator for CountOperator<'_> {
    fn next(&mut self) -> SpydResult<Option<Row>> {
        let Some(mut input) = self.input.take() else {
            return Ok(None);
        };
        let mut count = 0u64;
        while input.next()?.is_some() {
            count += 1;
        }
        Ok(Some(vec![Value::U64(count)]))
    }
}

// ------------------------------------------------------------ aggregation

// ------------------------------------------------------------- sketches

/// The number of registers of the approximate distinct sketch, as a power of
/// two: 4096 registers of one byte, which is 4 KiB for a group.
const HLL_PRECISION: u32 = 12;

/// The number of registers that a sketch holds, from its precision.
const HLL_REGISTERS: usize = 1 << HLL_PRECISION;

/// The hash of a value that the approximate distinct sketch keeps.
///
/// The sketch needs the bits of the hash to be spread evenly, not a hash that
/// an attacker cannot invert: a collision costs the estimate one entry, and
/// nothing else reads the hash. FNV-1a is one multiply and one exclusive or
/// per byte, and the finalizer of MurmurHash3 spreads the bits of the short
/// hash that a small value leaves. Both are fixed, so the estimate of a set of
/// values is the same in every run and on every host.
fn sketch_hash(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash ^= hash >> 33;
    hash = hash.wrapping_mul(0xff51_afd7_ed55_8ccd);
    hash ^= hash >> 33;
    hash = hash.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    hash ^= hash >> 33;
    hash
}

/// A HyperLogLog sketch: the approximate number of distinct values.
///
/// The sketch is a fixed array of one-byte registers. A value is hashed to 64
/// bits; the first [`HLL_PRECISION`] bits name its register, and the register
/// keeps the length of the run of zero bits that follows the prefix, so a
/// register of `r` says that a value with that prefix started with `r - 1`
/// zero bits. A long run is rare, so the registers of a large set are a
/// picture of how many values there are, and the estimate of the whole set is
/// the harmonic mean of the registers, corrected by how many stayed empty
/// while the set is still small enough for the empty registers to say more
/// than the set ones.
///
/// The relative error of the estimate has a standard deviation of
/// `1.04 / sqrt(4096)`, which is 1.63%, whatever the number of values.
///
/// Two sketches merge by taking the larger of every pair of registers: the
/// larger rank is the one that the value which produced it would have written
/// had it been added to the merged sketch, so a merge is exactly the sketch
/// that one pass over both inputs would have built, in any order and any
/// grouping of the parts.
#[derive(Clone, Serialize, Deserialize)]
struct HyperLogLog {
    /// One register per hash prefix, or empty for a sketch that was never
    /// touched by a value; a fresh sketch holds every register.
    registers: Vec<u8>,
}

impl HyperLogLog {
    /// The memory that a sketch holds, whatever it has seen.
    const BYTES: usize = HLL_REGISTERS;

    fn new() -> HyperLogLog {
        HyperLogLog {
            registers: vec![0; HLL_REGISTERS],
        }
    }

    /// Add one value, given as the bytes that decide whether two values are
    /// the same. The caller encodes the value with the collation of the
    /// aggregate, so two values that the collation cannot tell apart count
    /// once, exactly as `count(distinct ...)` counts them.
    fn add(&mut self, value: &[u8]) {
        let hash = sketch_hash(value);
        let index = (hash >> (64 - HLL_PRECISION)) as usize;
        // The remaining bits, with a set bit after the prefix so that the run
        // of zeros is never longer than the bits that are left.
        let rest = (hash << HLL_PRECISION) | (1 << (HLL_PRECISION - 1));
        let rank = (rest.leading_zeros() + 1) as u8;
        if rank > self.registers[index] {
            self.registers[index] = rank;
        }
    }

    /// Take every register of `other` that is larger than the one here. The
    /// merge is commutative and associative, and it never increases memory.
    fn merge(&mut self, other: &HyperLogLog) {
        for (register, other) in self.registers.iter_mut().zip(&other.registers) {
            if *other > *register {
                *register = *other;
            }
        }
    }

    /// The estimated number of distinct values, rounded to the nearest whole
    /// value.
    fn estimate(&self) -> u64 {
        let registers = HLL_REGISTERS as f64;
        let alpha = 0.7213 / (1.0 + 1.079 / registers);
        let mut inverse = 0.0;
        let mut empty = 0u32;
        for &register in &self.registers {
            inverse += 2f64.powi(-i32::from(register));
            if register == 0 {
                empty += 1;
            }
        }
        let raw = alpha * registers * registers / inverse;
        let estimate = if raw <= 2.5 * registers && empty > 0 {
            // A small set leaves most registers empty, and the number of the
            // ones that a value reached says more than the ranks do: linear
            // counting is the number of hashes that fill `empty` registers
            // before the registers that are full.
            registers * (registers / f64::from(empty)).ln()
        } else {
            raw
        };
        // A float to an integer cast saturates, so an out-of-range estimate
        // becomes the largest count rather than a wrapped one.
        estimate.round() as u64
    }
}

/// The weights at which the quantile digest folds neighbouring centroids.
///
/// A group keeps one centroid per `total / QUANTILE_COMPRESSION` values, so
/// the answer for a fraction lies within `2 * total / QUANTILE_COMPRESSION`
/// ranks of the requested one: at most 1% of the input, and exactly the value
/// at that rank while the digest holds at most 100 values.
const QUANTILE_COMPRESSION: u64 = 200;

/// The most centroids that a compressed digest holds.
///
/// Every pair of neighbours weighs more than the bound, so a digest of `n`
/// values with a bound of `2n / QUANTILE_COMPRESSION` holds fewer than
/// `QUANTILE_COMPRESSION + 1` of them; the reserve of one covers the centroid
/// that a compression adds at the end.
const QUANTILE_MAX_CENTROIDS: usize = QUANTILE_COMPRESSION as usize + 1;

/// The most values that wait for the next compression. The buffer is folded
/// into the centroids when it fills, which bounds the work per value.
const QUANTILE_BUFFER: usize = 2 * QUANTILE_COMPRESSION as usize;

/// One weighted point of a quantile digest: the mean of the values that it
/// stands for, and how many values those are.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
struct Centroid {
    mean: f64,
    weight: u64,
}

/// A bounded quantile digest: the approximate value at a fraction of the
/// ordered values, in the manner of a t-digest.
///
/// A value is buffered; when the buffer fills, the buffer and the centroids
/// are sorted together and folded into centroids whose weight stays under
/// `max(1, 2 * total / 200)`. Every centroid therefore covers a contiguous run
/// of at most that many ranks, so the mean of the centroid that covers rank
/// `r` is a value whose own rank is within that many ranks of `r`. The digest
/// holds at most [`QUANTILE_MAX_CENTROIDS`] centroids and at most
/// [`QUANTILE_BUFFER`] buffered values, and it keeps the smallest and the
/// largest value beside them, so the ends of the order are exact: about 6.4
/// KiB for a group, whatever the number of values.
///
/// Two digests merge by folding the centroids and the buffered values of both
/// into one pass, which keeps every centroid under the same bound because the
/// bound grows with the total weight that the merged digest holds.
#[derive(Clone, Serialize, Deserialize)]
struct QuantileDigest {
    /// The centroids, in the order of their means.
    centroids: Vec<Centroid>,
    /// The values that the next compression folds into the centroids.
    buffer: Vec<f64>,
    /// The number of values that the digest has seen, buffered or folded.
    total: u64,
    /// The smallest value, which the centroids alone would have folded into a
    /// mean and lost.
    minimum: Option<f64>,
    /// The largest value, for the same reason.
    maximum: Option<f64>,
}

impl QuantileDigest {
    /// The memory that a compressed digest holds, whatever it has seen: the
    /// centroids that it may hold, the buffer that it may fill, and the two
    /// ends of the order.
    const BYTES: usize =
        QUANTILE_MAX_CENTROIDS * std::mem::size_of::<Centroid>() + QUANTILE_BUFFER * 8 + 16;

    fn new() -> QuantileDigest {
        QuantileDigest {
            centroids: Vec::new(),
            buffer: Vec::new(),
            total: 0,
            minimum: None,
            maximum: None,
        }
    }

    /// Add one value. A value that is not finite has no place in the order,
    /// and it is skipped like a null rather than folded into a mean that a
    /// later query would read back as a value that never occurred.
    fn add(&mut self, value: f64) {
        if !value.is_finite() {
            return;
        }
        self.total = self.total.saturating_add(1);
        self.minimum = Some(self.minimum.map_or(value, |minimum| minimum.min(value)));
        self.maximum = Some(self.maximum.map_or(value, |maximum| maximum.max(value)));
        self.buffer.push(value);
        if self.buffer.len() >= QUANTILE_BUFFER {
            self.compress();
        }
    }

    /// Take every value of `other` into this digest.
    fn merge(&mut self, other: QuantileDigest) {
        self.centroids.extend(other.centroids);
        self.buffer.extend(other.buffer);
        self.total = self.total.saturating_add(other.total);
        if let Some(minimum) = other.minimum {
            self.minimum = Some(self.minimum.map_or(minimum, |mine| mine.min(minimum)));
        }
        if let Some(maximum) = other.maximum {
            self.maximum = Some(self.maximum.map_or(maximum, |mine| mine.max(maximum)));
        }
        // Folding both at once keeps every centroid inside the bound of the
        // merged total, which the bound of either part alone would not.
        self.compress();
    }

    /// Fold the buffer and the centroids into centroids whose weight is under
    /// the bound of the current total.
    fn compress(&mut self) {
        if self.total == 0 {
            self.buffer.clear();
            return;
        }
        let bound = (2 * self.total / QUANTILE_COMPRESSION).max(1);
        let mut entries: Vec<Centroid> =
            Vec::with_capacity(self.centroids.len() + self.buffer.len());
        entries.append(&mut self.centroids);
        entries.extend(
            self.buffer
                .drain(..)
                .map(|mean| Centroid { mean, weight: 1 }),
        );
        // Every value that reaches a digest is finite, so the order is total
        // and the sort is deterministic in the order of equal means as well.
        entries.sort_by(|left, right| {
            left.mean
                .partial_cmp(&right.mean)
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        let mut centroids: Vec<Centroid> = Vec::with_capacity(QUANTILE_MAX_CENTROIDS);
        for entry in entries {
            match centroids.last_mut() {
                Some(last) if last.weight + entry.weight <= bound => {
                    let weight = last.weight + entry.weight;
                    last.mean = (last.mean * last.weight as f64 + entry.mean * entry.weight as f64)
                        / weight as f64;
                    last.weight = weight;
                }
                _ => centroids.push(entry),
            }
        }
        self.centroids = centroids;
    }

    /// The value at `fraction` of the values that the digest holds, or `None`
    /// when it holds none.
    fn quantile(&mut self, fraction: f64) -> Option<f64> {
        self.compress();
        let total = self.total;
        if total == 0 {
            return None;
        }
        // The ends of the order are the values that only a digest which stores
        // every value on its own would keep, so the digest keeps them apart.
        if fraction <= 0.0 {
            return self.minimum;
        }
        if fraction >= 1.0 {
            return self.maximum;
        }
        // The 1-based rank of the answer.
        let rank = (fraction * (total - 1) as f64).floor() as u64 + 1;
        let rank = rank.clamp(1, total);
        let mut seen = 0u64;
        for centroid in &self.centroids {
            seen = seen.saturating_add(centroid.weight);
            if seen >= rank {
                return Some(centroid.mean);
            }
        }
        self.maximum
    }
}

/// The memory that the sketch of one aggregate holds for a group.
fn sketch_bytes(kind: AggregateKind) -> usize {
    match kind {
        AggregateKind::Exact(_) => 0,
        AggregateKind::ApproxCountDistinct => HyperLogLog::BYTES,
        AggregateKind::ApproxPercentile { .. } => QuantileDigest::BYTES,
        // A fit holds rows, not a sketch, and charges them as it takes them.
        AggregateKind::MlTrain { .. } | AggregateKind::UserDefined => 0,
    }
}

/// The memory that the sketches of every aggregate of a grouping hold for a
/// group.
fn sketches_bytes(aggregates: &[Aggregate]) -> usize {
    aggregates
        .iter()
        .map(|aggregate| sketch_bytes(aggregate.kind))
        .sum()
}

/// What an aggregate has seen of one group.
#[derive(Clone, Serialize, Deserialize)]
enum Accumulator {
    Count(u64),
    /// An exact sum in integers, or in a decimal of a fixed scale.
    Exact {
        sum: i128,
        scale: u8,
        count: u64,
    },
    Float {
        sum: f64,
        count: u64,
    },
    Extreme(Option<Value>),
    /// The registers of an approximate distinct count.
    Distinct(Box<HyperLogLog>),
    /// The centroids of an approximate percentile.
    Percentile(Box<QuantileDigest>),
    /// The rows of a fitted model: the target followed by the features, one
    /// vector per row.
    Training(Vec<Vec<f64>>),
    /// Intermediate accumulator state when a user-defined aggregate provides `combine`.
    UserDefinedState(Option<Value>),
    /// Buffered non-null inputs when a user-defined aggregate has no `combine`.
    UserDefinedRows(Vec<Value>),
}

fn overflow(what: &str) -> SpydError {
    QueryError::TypeError(format!("the {what} is out of range")).into()
}

impl Accumulator {
    fn new(aggregate: &Aggregate) -> Accumulator {
        match aggregate.kind {
            AggregateKind::Exact(AggregateFunction::Count) => Accumulator::Count(0),
            AggregateKind::Exact(AggregateFunction::Min | AggregateFunction::Max) => {
                Accumulator::Extreme(None)
            }
            AggregateKind::Exact(AggregateFunction::Sum | AggregateFunction::Avg) => {
                match aggregate.output {
                    DataType::F32 | DataType::F64 => Accumulator::Float { sum: 0.0, count: 0 },
                    // A sum of decimals adds at the scale of its result, and so
                    // does an average, whose result scale is at least the input's.
                    DataType::Decimal { scale, .. } => Accumulator::Exact {
                        sum: 0,
                        scale,
                        count: 0,
                    },
                    _ => Accumulator::Exact {
                        sum: 0,
                        scale: 0,
                        count: 0,
                    },
                }
            }
            AggregateKind::ApproxCountDistinct => {
                Accumulator::Distinct(Box::new(HyperLogLog::new()))
            }
            AggregateKind::ApproxPercentile { .. } => {
                Accumulator::Percentile(Box::new(QuantileDigest::new()))
            }
            // A fit keeps the rows it is given, because a model is fitted to
            // all of them at once rather than folded one at a time.
            AggregateKind::MlTrain { .. } => Accumulator::Training(Vec::new()),
            AggregateKind::UserDefined => {
                if aggregate
                    .user_defined
                    .as_ref()
                    .is_some_and(|uda| uda.combine.is_some())
                {
                    Accumulator::UserDefinedState(None)
                } else {
                    Accumulator::UserDefinedRows(Vec::new())
                }
            }
        }
    }

    fn add(
        &mut self,
        aggregate: &Aggregate,
        collation: Collation,
        value: Option<&Value>,
        now: i64,
    ) -> SpydResult<()> {
        let Some(value) = value else {
            // count() counts the row itself.
            if let Accumulator::Count(count) = self {
                *count += 1;
            }
            return Ok(());
        };
        if let Value::Null = value {
            return Ok(());
        }
        match self {
            Accumulator::Training(rows) => {
                let Value::Vector(vector) = value else {
                    return Err(QueryError::TypeError(format!(
                        "`ml_train` reads a vector field, and this is {}",
                        crate::types::display(value)
                    ))
                    .into());
                };
                rows.push(vector.iter().map(|value| f64::from(*value)).collect());
            }
            Accumulator::UserDefinedState(state_opt) => {
                let Some(uda) = &aggregate.user_defined else {
                    return Err(SpydError::Internal(
                        "missing compiled user aggregate definition".to_owned(),
                    ));
                };
                let state = match state_opt.take() {
                    Some(existing) => existing,
                    None => crate::udf_exec::eval_uda_init(uda, now)?,
                };
                let updated = crate::udf_exec::eval_uda_step(uda, state, value.clone(), now)?;
                *state_opt = Some(updated);
            }
            Accumulator::UserDefinedRows(rows) => {
                rows.push(value.clone());
            }
            Accumulator::Count(count) => *count += 1,
            Accumulator::Float { sum, count } => {
                *sum += Number::of(value)
                    .map(Number::to_f64)
                    .ok_or_else(|| overflow("sum"))?;
                *count += 1;
            }
            Accumulator::Exact { sum, scale, count } => {
                let lifted = match Number::of(value) {
                    Some(Number::Integer(integer)) => 10i128
                        .checked_pow(u32::from(*scale))
                        .and_then(|factor| integer.checked_mul(factor)),
                    Some(Number::Decimal {
                        mantissa,
                        scale: from,
                    }) if from <= *scale => 10i128
                        .checked_pow(u32::from(*scale - from))
                        .and_then(|factor| mantissa.checked_mul(factor)),
                    _ => None,
                }
                .ok_or_else(|| overflow("sum"))?;
                *sum = sum.checked_add(lifted).ok_or_else(|| overflow("sum"))?;
                *count += 1;
            }
            Accumulator::Extreme(best) => {
                let replace = match best {
                    None => true,
                    Some(current) => {
                        let order = sort_order_with(collation, value, current);
                        if aggregate.kind == AggregateKind::Exact(AggregateFunction::Min) {
                            order == std::cmp::Ordering::Less
                        } else {
                            order == std::cmp::Ordering::Greater
                        }
                    }
                };
                if replace {
                    *best = Some(value.clone());
                }
            }
            Accumulator::Distinct(sketch) => {
                // The encoding of a value is the one that the distinct sets of
                // an exact count use, so the two counts agree on which values
                // are the same.
                let mut encoded = Vec::new();
                group_key_with(&mut encoded, value, collation);
                sketch.add(&encoded);
            }
            Accumulator::Percentile(digest) => {
                let Some(number) = Number::of(value).map(Number::to_f64) else {
                    return Err(QueryError::TypeError(format!(
                        "`{}` reads numbers, and this is not one",
                        aggregate.kind.name()
                    ))
                    .into());
                };
                digest.add(number);
            }
        }
        Ok(())
    }

    fn merge(
        &mut self,
        other: Accumulator,
        aggregate: &Aggregate,
        collation: Collation,
        now: i64,
    ) -> SpydResult<()> {
        match (self, other) {
            (Accumulator::Count(left), Accumulator::Count(right)) => {
                *left = left.saturating_add(right)
            }
            (
                Accumulator::Exact {
                    sum: left,
                    scale: left_scale,
                    count: left_count,
                },
                Accumulator::Exact {
                    sum: right,
                    scale: right_scale,
                    count: right_count,
                },
            ) if *left_scale == right_scale => {
                *left = left.checked_add(right).ok_or_else(|| overflow("sum"))?;
                *left_count = left_count.saturating_add(right_count);
            }
            (
                Accumulator::Float {
                    sum: left,
                    count: left_count,
                },
                Accumulator::Float {
                    sum: right,
                    count: right_count,
                },
            ) => {
                *left += right;
                *left_count = left_count.saturating_add(right_count);
            }
            (Accumulator::Extreme(left), Accumulator::Extreme(right)) => {
                if let Some(candidate) = right {
                    let replace = match left {
                        None => true,
                        Some(current) => {
                            let order = sort_order_with(collation, &candidate, current);
                            if aggregate.kind == AggregateKind::Exact(AggregateFunction::Min) {
                                order == std::cmp::Ordering::Less
                            } else {
                                order == std::cmp::Ordering::Greater
                            }
                        }
                    };
                    if replace {
                        *left = Some(candidate);
                    }
                }
            }
            (Accumulator::Distinct(left), Accumulator::Distinct(right)) => left.merge(&right),
            (Accumulator::Percentile(left), Accumulator::Percentile(right)) => left.merge(*right),
            (Accumulator::UserDefinedState(left), Accumulator::UserDefinedState(right)) => {
                let Some(uda) = &aggregate.user_defined else {
                    return Err(SpydError::Internal(
                        "missing compiled user aggregate definition".to_owned(),
                    ));
                };
                match (left.take(), right) {
                    (None, None) => *left = None,
                    (Some(v), None) | (None, Some(v)) => *left = Some(v),
                    (Some(l), Some(r)) => {
                        *left = Some(crate::udf_exec::eval_uda_combine(uda, l, r, now)?);
                    }
                }
            }
            (Accumulator::UserDefinedRows(left), Accumulator::UserDefinedRows(right)) => {
                left.extend(right);
            }
            _ => {
                return Err(SpydError::Internal(
                    "two aggregate spill groups have different accumulator shapes".to_owned(),
                ));
            }
        }
        Ok(())
    }

    fn finish(self, aggregate: &Aggregate, now: i64) -> SpydResult<Value> {
        Ok(match self {
            Accumulator::UserDefinedState(state_opt) => {
                let Some(uda) = &aggregate.user_defined else {
                    return Err(SpydError::Internal(
                        "missing compiled user aggregate definition".to_owned(),
                    ));
                };
                let state = match state_opt {
                    Some(existing) => existing,
                    None => crate::udf_exec::eval_uda_init(uda, now)?,
                };
                crate::udf_exec::eval_uda_finalize(uda, state, now)?
            }
            Accumulator::UserDefinedRows(rows) => {
                let Some(uda) = &aggregate.user_defined else {
                    return Err(SpydError::Internal(
                        "missing compiled user aggregate definition".to_owned(),
                    ));
                };
                let mut state = crate::udf_exec::eval_uda_init(uda, now)?;
                for value in rows {
                    state = crate::udf_exec::eval_uda_step(uda, state, value, now)?;
                }
                crate::udf_exec::eval_uda_finalize(uda, state, now)?
            }
            Accumulator::Training(rows) => {
                // The model is fitted when the group is finished, from every
                // row the group saw. A statement that names a `k` fits a
                // nearest-neighbours model that reads that many rows;
                // otherwise a regression is the default, and a classification
                // is named by the aggregate's output type being boolean.
                let target = match aggregate.kind {
                    AggregateKind::MlTrain {
                        neighbours: Some(neighbours),
                    } => crate::ml::TrainingTarget::Neighbours { neighbours },
                    _ if aggregate.output == DataType::Bool => {
                        crate::ml::TrainingTarget::Classification
                    }
                    _ => crate::ml::TrainingTarget::Regression,
                };
                let model =
                    crate::ml::train(&rows, target, &crate::ml::TrainingOptions::default())?;
                Value::Text(Arc::from(serde_json::to_string(&model).map_err(
                    |cause| {
                        SpydError::Internal(format!("a trained model cannot be written: {cause}"))
                    },
                )?))
            }
            Accumulator::Count(count) => Value::U64(count),
            Accumulator::Extreme(best) => best.unwrap_or(Value::Null),
            Accumulator::Float { count: 0, .. } | Accumulator::Exact { count: 0, .. } => {
                Value::Null
            }
            Accumulator::Float { sum, count } => match aggregate.kind {
                AggregateKind::Exact(AggregateFunction::Avg) => Value::F64(sum / count as f64),
                _ => Value::F64(sum),
            },
            Accumulator::Exact { sum, scale, count } => {
                match (aggregate.kind, &aggregate.output) {
                    (AggregateKind::Exact(AggregateFunction::Avg), DataType::Decimal { .. }) => {
                        // The sum is at the scale of the result already; the
                        // division rounds half away from zero.
                        let count = i128::from(count);
                        let (quotient, remainder) = (sum / count, sum % count);
                        let rounded = if remainder.unsigned_abs() * 2 >= count.unsigned_abs() {
                            quotient + sum.signum()
                        } else {
                            quotient
                        };
                        Value::Decimal {
                            mantissa: rounded,
                            scale,
                        }
                    }
                    (AggregateKind::Exact(AggregateFunction::Avg), _) => {
                        Value::F64(sum as f64 / count as f64)
                    }
                    (_, DataType::Decimal { .. }) => Value::Decimal {
                        mantissa: sum,
                        scale,
                    },
                    (_, DataType::U64) => {
                        Value::U64(u64::try_from(sum).map_err(|_| overflow("sum"))?)
                    }
                    _ => Value::I64(i64::try_from(sum).map_err(|_| overflow("sum"))?),
                }
            }
            // An empty sketch estimates no values, and an empty digest has no
            // value to report: the answers are the ones that the exact
            // `count(distinct ...)` and `min` give for no row.
            Accumulator::Distinct(sketch) => Value::U64(sketch.estimate()),
            Accumulator::Percentile(mut digest) => {
                let AggregateKind::ApproxPercentile { fraction } = aggregate.kind else {
                    return Err(SpydError::Internal(
                        "an approximate percentile has no fraction".to_owned(),
                    ));
                };
                match digest.quantile(fraction) {
                    Some(value) => Value::F64(value),
                    None => Value::Null,
                }
            }
        })
    }
}

/// One group: its keys, what every aggregate has seen, and the values that
/// each distinct aggregate has counted.
struct Group {
    keys: Row,
    accumulators: Vec<Accumulator>,
    seen: Vec<Option<HashSet<Vec<u8>>>>,
}

/// The groups of one grouping set.
///
/// A grouping holds one of these per set, so a row reaches one group of every
/// set and the memory of the grouping is the memory of all of them. The keys
/// of a set are the positions of the grouping that the set groups by, in
/// ascending order, which is also the order in which their values are held.
struct GroupingSet {
    positions: Vec<usize>,
    /// Groups in the order in which their first row arrived.
    groups: Vec<Group>,
    index: HashMap<Vec<u8>, usize>,
}

#[derive(Serialize, Deserialize)]
struct SpillGroup {
    set: usize,
    key: Vec<u8>,
    keys: Row,
    accumulators: Vec<Accumulator>,
    seen: Vec<Option<HashSet<Vec<u8>>>>,
}

struct AggregateRun {
    reader: BufReader<File>,
    current: Option<SpillGroup>,
}

impl AggregateRun {
    fn open(path: &Path) -> SpydResult<AggregateRun> {
        let file = File::open(path).map_err(SpydError::Io)?;
        let mut run = AggregateRun {
            reader: BufReader::new(file),
            current: None,
        };
        run.advance()?;
        Ok(run)
    }

    fn advance(&mut self) -> SpydResult<()> {
        let mut length = [0u8; 4];
        match self.reader.read_exact(&mut length) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => {
                self.current = None;
                return Ok(());
            }
            Err(error) => return Err(SpydError::Io(error)),
        }
        let length = u32::from_le_bytes(length) as usize;
        if length > 64 * 1024 * 1024 {
            return Err(SpydError::Corruption(
                "an aggregate spill record is larger than the spill bound".to_owned(),
            ));
        }
        let mut body = vec![0u8; length];
        self.reader.read_exact(&mut body).map_err(SpydError::Io)?;
        self.current = Some(serde_json::from_slice(&body).map_err(|error| {
            SpydError::Corruption(format!("an aggregate spill record is damaged: {error}"))
        })?);
        Ok(())
    }
}

/// Fold one row into a grouping state.
///
/// This is the per-row half of an aggregate: it reads the keys, reads every
/// aggregate argument once, and adds the row to the group of every grouping
/// set. It is a free function because a worker of a parallel aggregate runs it
/// against **its own** state — the folding of two rows is independent as long
/// as neither sees the other's groups, and that is what lets the rows be split.
///
/// The memory of a new group is charged to the shared budget and reported in
/// `held`; a worker therefore cannot exceed the statement's memory even though
/// the fold runs on several threads.
#[allow(clippy::too_many_arguments)]
fn fold_row(
    row: &Row,
    states: &mut [GroupingSet],
    group: &[Expr],
    collations: &[Collation],
    aggregates: &[Aggregate],
    context: &Context<'_>,
    budget: &Budget,
    held: &mut usize,
    buffers: &mut FoldBuffers,
) -> SpydResult<()> {
    let FoldBuffers {
        keys,
        encoded,
        ends,
        arguments,
        group_key,
    } = buffers;
    keys.clear();
    encoded.clear();
    ends.clear();
    ends.push(0);
    for (position, expr) in group.iter().enumerate() {
        let value = expr.eval(row, context)?;
        group_key_with(encoded, &value, collations[position]);
        keys.push(value);
        ends.push(encoded.len());
    }
    // Every aggregate argument is read once for the row, however many grouping
    // sets the row reaches.
    for (position, aggregate) in aggregates.iter().enumerate() {
        arguments[position] = match &aggregate.argument {
            Some(argument) => Some(argument.eval(row, context)?),
            None => None,
        };
    }
    // A distinct key is memory too, and it is added after the group, so the
    // largest one this row can add is reserved first: a group that needs it is
    // spilled rather than failing at the insertion below.
    let mut largest_group = 0usize;
    for state in states.iter() {
        if state.positions.is_empty() {
            continue;
        }
        let mut key_size = 0;
        let mut values = Vec::with_capacity(state.positions.len());
        for &position in &state.positions {
            key_size += ends[position + 1] - ends[position];
            values.push(keys[position].clone());
        }
        largest_group = largest_group
            .max(key_size + row_size(&values) + 64 * aggregates.len() + sketches_bytes(aggregates));
    }
    let mut distinct_extra = 0usize;
    for (position, aggregate) in aggregates.iter().enumerate() {
        if !aggregate.distinct {
            continue;
        }
        let Some(value) = &arguments[position] else {
            continue;
        };
        if matches!(value, Value::Null) {
            continue;
        }
        let mut distinct = Vec::new();
        group_key_with(
            &mut distinct,
            value,
            aggregate
                .argument
                .as_ref()
                .map_or(Collation::Binary, Expr::collation),
        );
        distinct_extra = distinct_extra.saturating_add(distinct.len() + 48);
    }
    // The reservation is made through the budget itself, so it fails with the
    // budget's own message and is put back when it does. It is released again
    // below: only the group that is actually added charges its own size.
    // A group that will not fit is reported instead of added, so the caller
    // can spill its state and fold the row again. The parallel fold cannot
    // spill — a worker's state is private until it is merged — so it answers
    // this by falling back to the sequential fold.
    let reserve = largest_group.saturating_add(distinct_extra);
    if reserve > 0 && budget.used().saturating_add(reserve) > budget.limit() {
        return Err(SpydError::Internal("NEED_SPILL".to_owned()));
    }
    for state in states.iter_mut() {
        group_key.clear();
        for &position in &state.positions {
            group_key.extend_from_slice(&encoded[ends[position]..ends[position + 1]]);
        }
        let slot = match state.index.get(group_key.as_slice()) {
            Some(&slot) => slot,
            None if state.positions.is_empty() => 0,
            None => {
                let values: Vec<Value> = state
                    .positions
                    .iter()
                    .map(|&position| keys[position].clone())
                    .collect();
                let size = group_key.len()
                    + row_size(&values)
                    + 64 * aggregates.len()
                    + sketches_bytes(aggregates);
                budget.take(size)?;
                *held += size;
                let group = Group {
                    keys: values,
                    accumulators: aggregates.iter().map(Accumulator::new).collect(),
                    seen: aggregates
                        .iter()
                        .map(|aggregate| aggregate.distinct.then(HashSet::new))
                        .collect(),
                };
                state.groups.push(group);
                let slot = state.groups.len() - 1;
                state.index.insert(group_key.clone(), slot);
                slot
            }
        };
        let group = &mut state.groups[slot];
        for (position, aggregate) in aggregates.iter().enumerate() {
            let value = &arguments[position];
            if let (Some(seen), Some(value)) = (&mut group.seen[position], value) {
                if let Value::Null = value {
                    continue;
                }
                let mut distinct = Vec::new();
                group_key_with(
                    &mut distinct,
                    value,
                    aggregate
                        .argument
                        .as_ref()
                        .map_or(Collation::Binary, Expr::collation),
                );
                if seen.contains(&distinct) {
                    continue;
                }
                let size = distinct.len() + 48;
                budget.take(size)?;
                *held += size;
                seen.insert(distinct);
            }
            group.accumulators[position].add(
                aggregate,
                aggregate
                    .argument
                    .as_ref()
                    .map_or(Collation::Binary, Expr::collation),
                value.as_ref(),
                context.now,
            )?;
        }
    }
    Ok(())
}

impl<'a> AggregateOperator<'a> {
    /// Fold a batch of rows into the grouping.
    ///
    /// The rows of one batch are independent — folding one cannot see another's
    /// groups — so they are cut into slices and each worker folds its slice
    /// into a state of its own. The states are then merged with
    /// [`AggregateOperator::merge_group`], which is the operation the spill path
    /// already uses to combine two runs of the same grouping.
    ///
    /// This is the shape ClickHouse uses for an aggregation: every thread keeps
    /// a partial hash table and the partials are merged at the end. It pays
    /// only when the merge can look a group up in its own index instead of
    /// scanning for it — the first attempt here merged by linear search, which
    /// is quadratic in the groups a worker holds, and it made every grouping
    /// slower.
    fn fold_batch(&mut self, batch: Vec<Row>, states: &mut [GroupingSet]) -> SpydResult<()> {
        self.folded_rows = self.folded_rows.saturating_add(batch.len());
        let workers = self.runtime.parallelism.min(batch.len()).max(1);
        // A worker's state is private until it is merged, so it has nowhere to
        // put a group that does not fit; the split is used only where the
        // statement is nowhere near its limit and nothing has spilled yet.
        // The split pays only when a worker's private table is mostly its own
        // new groups. When the group space is dense — a thousand groups over
        // two hundred thousand rows — every worker builds all thousand groups,
        // so the fold allocates `workers` times the groups for no gain. When it
        // is sparse — one row per group — a worker sees only its own slice's
        // groups and the total allocation is the same as folding sequentially.
        // The density is measured from the groups already built, so the choice
        // follows the data rather than a guess.
        // A slice of this batch is `batch.len() / workers` rows, and it meets
        // the groups already built. The split pays only while those groups are
        // still few compared with the rows: then most of what a worker folds
        // opens a group nobody else has. Once the group table is dense — a
        // thousand groups met within a two-thousand-row slice — every worker
        // rebuilds all of them, and the fold allocates `workers` times the
        // groups for no gain.
        let slice = batch.len().div_ceil(workers);
        let groups = states.iter().map(|state| state.groups.len()).sum::<usize>();
        // The first batch has no group table to learn from, so it is folded
        // sequentially: deciding blind is what made the first version split a
        // dense grouping into eight copies of the same table.
        //
        // A split pays when the group table is LARGE compared with a slice:
        // then each worker meets only a few of the groups that already exist
        // and opens most of them itself, so no table is duplicated. It loses
        // when the table is small enough that every worker rebuilds all of it,
        // which allocates `workers` times the groups for nothing — a thousand
        // groups met inside a two-thousand-row slice is exactly that case.
        let sparse = groups > 0 && groups >= slice;
        // `SPYD_NO_PFOLD` turns the split off, so the differential tests can
        // require the two paths to agree and the benchmark can measure them in
        // one process.
        let enabled = std::env::var_os("SPYD_NO_PFOLD").is_none();
        let parallel = enabled
            && workers > 1
            && batch.len() >= AGGREGATE_SPLIT_ROWS
            && self.runs.is_empty()
            && sparse
            && self.runtime.budget.used() < self.runtime.budget.limit() / 4;
        if parallel {
            match self.fold_parallel(&batch) {
                Ok(()) => return Ok(()),
                // A worker found that its state needs room. Nothing was kept,
                // so the sequential fold answers the batch instead.
                Err(error) if matches!(&error, SpydError::Internal(text) if text == "NEED_SPILL") =>
                    {}
                Err(error) => return Err(error),
            }
        }
        self.fold_sequential(&batch, states)
    }

    /// Fold a batch on this thread, spilling its state when it fills.
    fn fold_sequential(&mut self, batch: &[Row], states: &mut [GroupingSet]) -> SpydResult<()> {
        let mut buffers = FoldBuffers::new(self.group.len(), self.aggregates.len());
        for row in batch {
            let folded = fold_row(
                row,
                states,
                self.group,
                &self.collations,
                self.aggregates,
                &self.runtime.context,
                self.runtime.budget,
                &mut self.held,
                &mut buffers,
            );
            match folded {
                Ok(()) => {}
                // The state has no room for this row, so the groups it holds
                // are spilled and the row is folded again.
                Err(error) if matches!(&error, SpydError::Internal(text) if text == "NEED_SPILL") =>
                {
                    self.spill_states(states)?;
                    fold_row(
                        row,
                        states,
                        self.group,
                        &self.collations,
                        self.aggregates,
                        &self.runtime.context,
                        self.runtime.budget,
                        &mut self.held,
                        &mut buffers,
                    )?;
                }
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// Fold a batch across the workers, keeping their partial groupings.
    fn fold_parallel(&mut self, batch: &[Row]) -> SpydResult<()> {
        let workers = self.runtime.parallelism.min(batch.len()).max(1);
        let positions = self.set_positions();
        let chunk = batch.len().div_ceil(workers);
        let results: Vec<SpydResult<PartialGrouping>> = {
            let group = self.group;
            let collations = &self.collations;
            let aggregates = self.aggregates;
            let budget = self.runtime.budget;
            let context = WorkerContext::of(&self.runtime.context);
            let slices: Vec<&[Row]> = batch.chunks(chunk).collect();
            std::thread::scope(|scope| {
                let mut handles = Vec::with_capacity(slices.len());
                for (index, rows) in slices.into_iter().enumerate() {
                    let positions: Vec<Vec<usize>> = positions.clone();
                    let fallback: Vec<Vec<usize>> = positions.clone();
                    let spawned = std::thread::Builder::new()
                        .name(format!("spyd-aggregate-{index}"))
                        .stack_size(2 * 1024 * 1024)
                        .spawn_scoped(scope, move || {
                            fold_slice(
                                rows, positions, group, collations, aggregates, &context, budget,
                            )
                        });
                    match spawned {
                        Ok(handle) => handles.push(handle),
                        // A host that refuses a thread must slow the fold down,
                        // not fail it.
                        Err(_) => handles.push(scope.spawn(move || {
                            fold_slice(
                                rows, fallback, group, collations, aggregates, &context, budget,
                            )
                        })),
                    }
                }
                handles
                    .into_iter()
                    .map(|handle| match handle.join() {
                        Ok(result) => result,
                        Err(_) => Err(SpydError::Internal(
                            "a worker of an aggregate panicked".to_owned(),
                        )),
                    })
                    .collect()
            })
        };
        for result in results {
            let partial = result?;
            self.held += partial.held;
            self.partials.push(partial.sets);
        }
        Ok(())
    }

    /// Merge the partial groupings that the workers kept into `states`.
    ///
    /// This runs once, when the input is exhausted, so every group a worker
    /// folded is looked up in the reporting state exactly once however many
    /// batches the input took.
    fn merge_partials(&mut self, states: &mut [GroupingSet]) -> SpydResult<()> {
        for partial in std::mem::take(&mut self.partials) {
            for (set, own) in partial.into_iter().enumerate() {
                merge_partial(&mut states[set], own, self)?;
            }
        }
        Ok(())
    }
}

/// The rows a parallel fold keeps in flight before it merges.
///
/// The aggregate asks its input for this many rows at once, so a slice is worth
/// a thread and a merge. With the scan batch it reads, a slice of 256 rows was
/// too small: the merge cost more than folding the rows it recovered.
const AGGREGATE_SPLIT_ROWS: usize = 16_384;

/// The buffers one fold reuses from row to row.
struct FoldBuffers {
    keys: Vec<Value>,
    encoded: Vec<u8>,
    ends: Vec<usize>,
    arguments: Vec<Option<Value>>,
    group_key: Vec<u8>,
}

impl FoldBuffers {
    fn new(keys: usize, aggregates: usize) -> FoldBuffers {
        FoldBuffers {
            keys: Vec::with_capacity(keys),
            encoded: Vec::new(),
            ends: Vec::with_capacity(keys + 1),
            arguments: vec![None; aggregates],
            group_key: Vec::new(),
        }
    }
}

/// One worker's grouping, and how much memory it holds.
struct PartialGrouping {
    sets: Vec<GroupingSet>,
    held: usize,
}

/// Fold one slice of rows into a worker's own grouping.
fn fold_slice(
    rows: &[Row],
    positions: Vec<Vec<usize>>,
    group: &[Expr],
    collations: &[Collation],
    aggregates: &[Aggregate],
    context: &WorkerContext<'_>,
    budget: &Budget,
) -> SpydResult<PartialGrouping> {
    let context = context.context();
    let mut sets: Vec<GroupingSet> = positions
        .into_iter()
        .map(|positions| {
            // A set that holds no key has one group from the start, exactly as
            // the operator seeds it: `fold_row` reaches slot zero for such a
            // set without inserting anything.
            let mut groups = Vec::new();
            if positions.is_empty() {
                groups.push(Group {
                    keys: Vec::new(),
                    accumulators: aggregates.iter().map(Accumulator::new).collect(),
                    seen: aggregates
                        .iter()
                        .map(|aggregate| aggregate.distinct.then(HashSet::new))
                        .collect(),
                });
            }
            GroupingSet {
                positions,
                groups,
                index: HashMap::new(),
            }
        })
        .collect();
    let mut held = 0usize;
    let mut buffers = FoldBuffers::new(group.len(), aggregates.len());
    for row in rows {
        fold_row(
            row,
            &mut sets,
            group,
            collations,
            aggregates,
            &context,
            budget,
            &mut held,
            &mut buffers,
        )?;
    }
    Ok(PartialGrouping { sets, held })
}

/// Merge one worker's partial grouping into the operator's.
///
/// Every group of the partial is looked up in the target's own index, so the
/// merge is linear in the groups the worker holds. The first version of this
/// searched the index for each group instead, which is quadratic and made
/// every grouping slower.
fn merge_partial(
    target: &mut GroupingSet,
    own: GroupingSet,
    operator: &AggregateOperator<'_>,
) -> SpydResult<()> {
    let GroupingSet {
        positions,
        groups,
        index,
    } = own;
    // A set that holds no key has exactly one group and no index entry: it is
    // the global aggregate, and its group is merged into the target's own.
    if positions.is_empty() {
        let mut groups = groups.into_iter();
        if let Some(group) = groups.next()
            && let Some(existing) = target.groups.first_mut()
        {
            operator.merge_group(existing, group)?;
        }
        return Ok(());
    }
    // The index maps a key to its slot, so the pairs are walked in slot order:
    // that is the order the groups were created in, which is the order the
    // answer reports them.
    let mut slots: Vec<Option<Group>> = groups.into_iter().map(Some).collect();
    let mut pairs: Vec<(usize, Vec<u8>)> =
        index.into_iter().map(|(key, slot)| (slot, key)).collect();
    pairs.sort_unstable_by_key(|(slot, _)| *slot);
    for (slot, key) in pairs {
        let Some(group) = slots[slot].take() else {
            continue;
        };
        match target.index.get(&key) {
            Some(&existing) => operator.merge_group(&mut target.groups[existing], group)?,
            None => {
                target.groups.push(group);
                let slot = target.groups.len() - 1;
                target.index.insert(key, slot);
            }
        }
    }
    Ok(())
}

/// The nanoseconds spent in `get_many`, and how many batches it served.
pub static GET_NANOS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
pub static N_ACC: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// Nanoseconds spent reading segment bytes from the store.
pub static IO_NANOS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// Nanoseconds spent decoding vectors for the vector aggregate.
/// Nanoseconds spent folding vector partials.
/// Nanoseconds spent reading the row count of a segment.
pub static GET_COUNT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// The number of index-entry batches a scan has asked the store for.
pub static FILL_BATCHES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// The entries those batches held.
pub static FILL_ENTRIES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// A column count over a full columnar scan. It decodes only the columns that
struct AggregateOperator<'a> {
    input: Option<Box<dyn Operator + 'a>>,
    group: &'a [Expr],
    /// The collation of every key of the grouping, in the order of `group`.
    collations: Vec<Collation>,
    sets: &'a GroupingSets,
    aggregates: &'a [Aggregate],
    runtime: &'a Runtime<'a>,
    output: VecDeque<Row>,
    held: usize,
    spill: Option<SpillArea>,
    runs: Vec<AggregateRun>,
    /// How many rows the fold has read, for deciding whether the group space
    /// is sparse enough that splitting pays.
    folded_rows: usize,
    /// The partial groupings that the workers folded, merged once when the
    /// input is exhausted.
    ///
    /// ClickHouse keeps one hash table per aggregation thread and merges the
    /// partials at the end; merging them into the reporting state after every
    /// batch would re-merge the same groups over and over, which is what made
    /// the first attempt here slower as the grouping grew.
    partials: Vec<Vec<GroupingSet>>,
}

impl AggregateOperator<'_> {
    fn new_group(&self, keys: Row) -> Group {
        Group {
            keys,
            accumulators: self.aggregates.iter().map(Accumulator::new).collect(),
            seen: self
                .aggregates
                .iter()
                .map(|aggregate| aggregate.distinct.then(HashSet::new))
                .collect(),
        }
    }

    fn group_size(&self, key: &[u8], group: &Group) -> usize {
        let mut size = key.len()
            + row_size(&group.keys)
            + 64 * self.aggregates.len()
            + sketches_bytes(self.aggregates);
        for seen in group.seen.iter().flatten() {
            size += seen.iter().map(|value| value.len() + 48).sum::<usize>();
        }
        size
    }

    fn spill_states(&mut self, states: &mut [GroupingSet]) -> SpydResult<()> {
        let mut records = Vec::new();
        for (set, state) in states.iter_mut().enumerate() {
            if state.positions.is_empty() {
                continue;
            }
            let groups = std::mem::take(&mut state.groups);
            let index = std::mem::take(&mut state.index);
            let mut slots: Vec<Option<Group>> = groups.into_iter().map(Some).collect();
            for (key, slot) in index {
                let Some(group) = slots[slot].take() else {
                    continue;
                };
                let size = self.group_size(&key, &group);
                self.runtime.budget.give_back(size);
                self.held = self.held.saturating_sub(size);
                records.push(SpillGroup {
                    set,
                    key,
                    keys: group.keys,
                    accumulators: group.accumulators,
                    seen: group.seen,
                });
            }
        }
        if records.is_empty() {
            return Ok(());
        }
        records.sort_by(|left, right| (left.set, &left.key).cmp(&(right.set, &right.key)));
        if self.spill.is_none() {
            self.spill = Some(SpillArea::new()?);
        }
        let area = self.spill.as_mut().expect("the spill area was created");
        let (path, mut writer) = area.writer()?;
        for record in records {
            let body = serde_json::to_vec(&record).map_err(|error| {
                SpydError::Internal(format!(
                    "an aggregate spill record cannot be encoded: {error}"
                ))
            })?;
            writer
                .write_all(&(body.len() as u32).to_le_bytes())
                .and_then(|()| writer.write_all(&body))
                .map_err(SpydError::Io)?;
        }
        writer.flush().map_err(SpydError::Io)?;
        drop(writer);
        self.runs.push(AggregateRun::open(&path)?);
        Ok(())
    }

    /// Add one group's state to another's.
    ///
    /// An exact `count(distinct ...)` is a `Count` that was incremented once
    /// for every value its `seen` set gained, so the two cannot be merged
    /// independently: the counter has to gain exactly the values that are new
    /// to the target, which is why the set is kept beside the accumulator.
    /// Every other accumulator merges on its own.
    fn merge_group(&self, target: &mut Group, source: Group) -> SpydResult<()> {
        for (position, aggregate) in self.aggregates.iter().enumerate() {
            let collation = aggregate
                .argument
                .as_ref()
                .map_or(Collation::Binary, Expr::collation);
            match (&mut target.seen[position], &source.seen[position]) {
                (Some(target_seen), Some(source_seen)) => {
                    let mut gained = 0u64;
                    for value in source_seen {
                        if target_seen.insert(value.clone()) {
                            gained += 1;
                        }
                    }
                    let mut merged = source.accumulators[position].clone();
                    if let Accumulator::Count(count) = &mut merged {
                        // The source counted `source_seen.len()`; the target
                        // gains only the values it did not have.
                        *count = gained;
                    }
                    target.accumulators[position].merge(
                        merged,
                        aggregate,
                        collation,
                        self.runtime.context.now,
                    )?;
                }
                _ => {
                    target.accumulators[position].merge(
                        source.accumulators[position].clone(),
                        aggregate,
                        collation,
                        self.runtime.context.now,
                    )?;
                }
            }
        }
        Ok(())
    }

    fn group_row(&self, set: usize, group: Group) -> SpydResult<Row> {
        let width = self.group.len();
        let mut row = vec![Value::Null; width];
        let positions = match self.sets {
            GroupingSets::All => (0..width).collect::<Vec<_>>(),
            GroupingSets::Sets(sets) => sets[set].clone(),
        };
        for (slot, position) in positions.iter().enumerate() {
            row[*position] = group.keys[slot].clone();
        }
        for (accumulator, aggregate) in group.accumulators.into_iter().zip(self.aggregates) {
            row.push(accumulator.finish(aggregate, self.runtime.context.now)?);
        }
        Ok(row)
    }

    fn merge_runs(&mut self, states: &[GroupingSet]) -> SpydResult<()> {
        let mut runs = std::mem::take(&mut self.runs);
        loop {
            let mut best: Option<(usize, Vec<u8>)> = None;
            for run in &runs {
                let Some(current) = &run.current else {
                    continue;
                };
                let replace = match &best {
                    None => true,
                    Some((set, key)) => (current.set, &current.key) < (*set, key),
                };
                if replace {
                    best = Some((current.set, current.key.clone()));
                }
            }
            let Some((set, key)) = best else {
                break;
            };
            let mut group: Option<Group> = None;
            for run in &mut runs {
                let matches = run
                    .current
                    .as_ref()
                    .is_some_and(|current| current.set == set && current.key == key);
                if !matches {
                    continue;
                }
                let record = run.current.take().expect("the current record matches");
                run.advance()?;
                let candidate = Group {
                    keys: record.keys,
                    accumulators: record.accumulators,
                    seen: record.seen,
                };
                if let Some(group) = &mut group {
                    self.merge_group(group, candidate)?;
                } else {
                    group = Some(candidate);
                }
            }
            if let Some(group) = group {
                let row = self.group_row(set, group)?;
                self.output.push_back(row);
            }
        }
        self.runs = runs;
        for (set, state) in states.iter().enumerate() {
            if !state.positions.is_empty() {
                continue;
            }
            for group in &state.groups {
                let group = Group {
                    keys: group.keys.clone(),
                    accumulators: group.accumulators.clone(),
                    seen: group.seen.clone(),
                };
                let row = self.group_row(set, group)?;
                self.output.push_back(row);
            }
        }
        Ok(())
    }

    fn run(&mut self) -> SpydResult<()> {
        let Some(mut input) = self.input.take() else {
            return Ok(());
        };
        if self.sets.len() > MAX_GROUPING_SETS {
            return Err(QueryError::TypeError(format!(
                "the grouping holds {} grouping sets, more than the {MAX_GROUPING_SETS} that a \
                 grouping may have",
                self.sets.len()
            ))
            .into());
        }
        // Every key of the grouping is computed once for a row, and its
        // encoded form is the part of a group key that the key contributes.
        let mut states: Vec<GroupingSet> = Vec::with_capacity(self.sets.len());
        for positions in self.set_positions() {
            // A set that holds no key has one group from the start, so that
            // it produces its row even when the input is empty. Every other
            // set starts with no group and produces no row for no input.
            let mut state = GroupingSet {
                groups: Vec::new(),
                index: HashMap::new(),
                positions,
            };
            let size = 64 + state.positions.len() * std::mem::size_of::<usize>();
            self.runtime.budget.take(size)?;
            self.held += size;
            if state.positions.is_empty() {
                state.groups.push(self.new_group(Vec::new()));
            }
            states.push(state);
        }
        // The fold asks for enough rows that a worker's slice is worth a
        // thread. The scan under it still reads in its own batches; asking for
        // more rows only means it fills a larger buffer before handing them
        // over.
        while let Some(batch) = input.next_batch(AGGREGATE_SPLIT_ROWS)? {
            if batch.is_empty() {
                break;
            }
            self.fold_batch(batch, &mut states)?;
        }
        // The workers' partial groupings are merged once, here, so a group is
        // looked up in the reporting state once however many batches it took.
        self.merge_partials(&mut states)?;
        // The rows come set by set, in the order in which the sets are
        // written, and within a set in the order in which its groups were
        // first seen. A key that the set leaves out reads null.
        if !self.runs.is_empty() {
            self.spill_states(&mut states)?;
            self.merge_runs(&states)?;
            self.output.make_contiguous();
            return Ok(());
        }
        let width = self.group.len();
        for state in states {
            let GroupingSet {
                positions, groups, ..
            } = state;
            for group in groups {
                let mut row = vec![Value::Null; width];
                for (slot, position) in positions.iter().enumerate() {
                    row[*position] = group.keys[slot].clone();
                }
                for (accumulator, aggregate) in group.accumulators.into_iter().zip(self.aggregates)
                {
                    row.push(accumulator.finish(aggregate, self.runtime.context.now)?);
                }
                self.output.push_back(row);
            }
        }
        Ok(())
    }

    /// The keys that each grouping set groups by.
    fn set_positions(&self) -> Vec<Vec<usize>> {
        match self.sets {
            GroupingSets::All => vec![(0..self.group.len()).collect()],
            GroupingSets::Sets(sets) => sets.clone(),
        }
    }
}

impl Operator for AggregateOperator<'_> {
    fn next(&mut self) -> SpydResult<Option<Row>> {
        self.run()?;
        Ok(self.output.pop_front())
    }
}

/// How many left rows one worker of a parallel join probe holds at a time.
///
/// A worker resolves its own rows to the matches they name and hands the
/// result back; the batch bounds how much of that result one worker holds
/// before it is merged, and with it the memory the probe can reach.
const JOIN_PROBE_BATCH: usize = 1_024;

/// The rows one worker of a parallel join probe found for the left rows it was
/// given, and which right rows they matched.
struct ProbeResult {
    rows: Vec<Row>,
    /// The right rows that some left row matched.
    matched: Vec<usize>,
}

/// Resolve a batch of left rows to the rows a join emits for them.
///
/// This is the row-local half of the join: the right-side table is immutable
/// while it is probed, so every left row can be resolved without touching
/// another. That is what lets the batches run on several threads. The one
/// shared effect — a right row that found a match — is reported as a list of
/// positions rather than written, so no worker holds a lock while it evaluates
/// a condition.
#[allow(clippy::too_many_arguments)]
fn probe_batch(
    left: &[Row],
    table: &HashMap<Vec<u8>, Vec<usize>>,
    built: &[Row],
    kind: JoinKind,
    condition: Option<&Expr>,
    equal: &[(Expr, Expr, Collation)],
    context: &Context<'_>,
    left_width: usize,
    right_width: usize,
    budget: &Budget,
) -> SpydResult<ProbeResult> {
    let all: Vec<usize> = if equal.is_empty() {
        (0..built.len()).collect()
    } else {
        Vec::new()
    };
    let mut rows = Vec::new();
    let mut matched = Vec::new();
    for (index, row) in left.iter().enumerate() {
        budget.check_deadline_every(index)?;
        // The candidate list is only read, so it is borrowed rather than
        // copied: a `Vec` per left row was 20.7 ms of the probe's work on
        // 100 000 rows, and the rows it copied already live in `table`.
        let candidates: &[usize] = if equal.is_empty() {
            &all
        } else if let Some(key) = join_key(row, true, equal, context)? {
            table.get(&key).map(Vec::as_slice).unwrap_or(&[])
        } else {
            &[]
        };
        let mut found = false;
        for (candidate_index, &position) in candidates.iter().enumerate() {
            if candidate_index.is_multiple_of(256) {
                budget.check_deadline()?;
            }
            let mut combined = Vec::with_capacity(left_width + right_width);
            combined.extend(row.iter().cloned());
            combined.extend(built[position].iter().cloned());
            if let Some(condition) = condition
                && !condition.holds(&combined, context)?
            {
                continue;
            }
            found = true;
            matched.push(position);
            match kind {
                JoinKind::Semi | JoinKind::Anti => break,
                _ => rows.push(combined),
            }
        }
        match kind {
            JoinKind::Semi if found => rows.push(row.clone()),
            JoinKind::Anti if !found => rows.push(row.clone()),
            JoinKind::Left | JoinKind::Full if !found => {
                let mut extended = row.clone();
                extended.resize(left_width + right_width, Value::Null);
                rows.push(extended);
            }
            _ => {}
        }
    }
    Ok(ProbeResult { rows, matched })
}

/// The key of a row for a join's equalities, or `None` when one is null.
fn join_key(
    row: &[Value],
    left: bool,
    equal: &[(Expr, Expr, Collation)],
    context: &Context<'_>,
) -> SpydResult<Option<Vec<u8>>> {
    let mut key = Vec::new();
    for (on_left, on_right, collation) in equal {
        let value = if left { on_left } else { on_right }.eval(row, context)?;
        if value.is_null() {
            return Ok(None);
        }
        group_key_with(&mut key, &value, *collation);
    }
    Ok(Some(key))
}

/// A column count over a full columnar scan. It decodes only the columns that
/// the filter reads, and none at all when the count is unfiltered.
struct ColumnarCountOperator<'a> {
    runtime: &'a Runtime<'a>,
    scan: &'a Scan,
    codec: RowCodec,
    predicate: Option<crate::vector::Predicate>,
    needed: Vec<bool>,
    segment_next: Option<Vec<u8>>,
    segment_end: Option<Vec<u8>>,
    output: Option<Row>,
    done: bool,
    /// Whether every segment ordinal is live, so the visibility map is not
    /// needed.
    append_only: bool,
}

impl<'a> ColumnarCountOperator<'a> {
    fn try_open(input: &'a Plan, runtime: &'a Runtime<'a>) -> SpydResult<Option<Self>> {
        let Plan::Scan(scan) = input else {
            return Ok(None);
        };
        if !scan.collection.can_scan_segments()
            || !matches!(scan.access, Access::Full)
            || scan.security_filter.is_some()
            || !scan.masks.is_empty()
            || !scan.audit_rules.is_empty()
            || !scan.collection.downsample.is_empty()
            || !runtime.columnar_vectorized
        {
            return Ok(None);
        }
        let predicate = match &scan.filter {
            Some(filter) => match crate::vector::compile(filter, &[], &runtime.context) {
                Some(predicate) => Some(predicate),
                None => return Ok(None),
            },
            None => None,
        };
        let codec = RowCodec::new(Arc::clone(&scan.collection))
            .with_keyring(runtime.keyring.clone())
            .with_tenant(runtime.tenant);
        let mut needed = vec![false; scan.columns.len()];
        if let Some(filter) = &scan.filter {
            let mut columns = Vec::new();
            filter.columns(&mut columns);
            for position in columns {
                if let Some(needed) = needed.get_mut(position) {
                    *needed = true;
                }
            }
        }
        // The primary key is always decoded: a collection that has been updated
        // or deleted proves an ordinal live by rebuilding its row key, which
        // reads the key columns whether a filter exists or not. Marking them
        // only under a filter left that check indexing an empty column.
        for position in &codec.key {
            needed[*position] = true;
        }
        let prefix = columnar::collection_prefix(codec.tenant(), scan.collection.id);
        let end = prefix_end(&prefix);
        let append_only = columnar_is_append_only(&codec, runtime.engine)?;
        Ok(Some(ColumnarCountOperator {
            runtime,
            scan,
            codec,
            predicate,
            needed,
            segment_next: Some(prefix),
            segment_end: end,
            output: None,
            done: false,
            append_only,
        }))
    }

    fn run(&mut self) -> SpydResult<()> {
        if self.done {
            return Ok(());
        }
        // The map is only needed when an ordinal can have been superseded.
        // An append-only collection never has one, so building it would pay a
        // walk of every row key for nothing.
        // The segments a write has touched, which are the only ones whose
        // ordinals can have been superseded. A segment the stamp does not name
        // is the rows it was written as, exactly as in an append-only
        // collection. With a stamp the walk is not needed at all: the few
        // touched segments prove their ordinals live by rebuilding each row key,
        // which costs one `get` per row **of those segments** rather than a walk
        // of every row key of the collection.
        let touched = if self.append_only || self.scan.filter.is_some() {
            None
        } else {
            crate::columnar::MutationStamp::read(
                self.runtime.engine,
                self.runtime.tenant,
                self.scan.collection.id,
            )?
        };
        let visible = if self.append_only || self.scan.filter.is_some() || touched.is_some() {
            None
        } else {
            Some(pointer_map(&self.codec, self.runtime.engine)?)
        };
        let mut count = 0u64;
        while let Some(start) = self.segment_next.take() {
            let batch = self.runtime.engine.scan_keys_batch(
                &start,
                self.segment_end.as_deref(),
                SEGMENT_BATCH,
            )?;
            self.segment_next = batch.resume;
            let layout = self.codec.columnar_layout();
            for key in batch.keys {
                let segment = columnar::segment_number(&key)?;
                if self.runtime.columnar_zone_maps
                    && let Some(filter) = &self.scan.filter
                {
                    let stats_key =
                        columnar::stats_key(self.codec.tenant(), self.scan.collection.id, segment);
                    if let Some(stats) = self.runtime.engine.get(&stats_key)?
                        && let Ok(stats) = columnar::decode_stats(&layout, &stats)
                        && crate::zonemap::can_skip(
                            filter,
                            &stats,
                            layout.fields,
                            &vec![false; layout.fields.len()],
                            &self.runtime.context,
                        )?
                    {
                        continue;
                    }
                }
                let Some(value) = self.runtime.engine.get(&key)? else {
                    continue;
                };
                // Counting the rows of a segment needs the segment's row count
                // and nothing else. Reading it from the header avoids expanding
                // every column of every segment into `Value`s — which is what
                // `| count` used to do, to then add one per row. It is only
                // sound where every ordinal is live: a null-able predicate or a
                // superseded ordinal needs the rows themselves, so both take the
                // decode below.
                if self.predicate.is_none()
                    && (self.append_only
                        || touched
                            .as_ref()
                            .is_some_and(|stamp| !stamp.touches(segment)))
                {
                    let rows = columnar::vector_row_count_verified(&value, false)?;
                    count = count.saturating_add(rows as u64);
                    continue;
                }
                let decoded = columnar::decode_batch_selected(&layout, &value, Some(&self.needed))?;
                let truth = self
                    .predicate
                    .as_ref()
                    .map(|predicate| predicate.evaluate(&decoded));
                for ordinal in 0..decoded.row_count {
                    self.runtime.budget.check_deadline()?;
                    if truth.as_ref().is_some_and(|truth| truth.yes[ordinal] == 0) {
                        continue;
                    }
                    if self.append_only
                        || touched
                            .as_ref()
                            .is_some_and(|stamp| !stamp.touches(segment))
                    {
                        // Nothing has ever superseded an ordinal of this
                        // segment, so every one of them is the row it was
                        // written as. The stamp is what makes that true for a
                        // segment a *different* write touched.
                        count = count.saturating_add(1);
                    } else if let Some(map) = &visible {
                        if pointer_live(map, segment, ordinal as u32) {
                            count = count.saturating_add(1);
                        }
                    } else {
                        let mut key_row = vec![Value::Null; self.codec.fields.len()];
                        for position in &self.codec.key {
                            key_row[*position] = decoded.columns[*position][ordinal].clone();
                        }
                        let row_key = self.codec.row_key(&key_row)?;
                        let pointer = columnar::encode_pointer(columnar::Pointer {
                            segment,
                            ordinal: ordinal as u32,
                        });
                        if self.runtime.engine.get(&row_key)?.as_deref() == Some(pointer.as_slice())
                        {
                            count = count.saturating_add(1);
                        }
                    }
                }
            }
        }
        self.output = Some(vec![Value::U64(count)]);
        self.done = true;
        Ok(())
    }
}

impl Operator for ColumnarCountOperator<'_> {
    fn next(&mut self) -> SpydResult<Option<Row>> {
        self.run()?;
        Ok(self.output.take())
    }
}

impl Drop for AggregateOperator<'_> {
    fn drop(&mut self) {
        self.runtime.budget.give_back(self.held);
    }
}

struct ColumnarGroup {
    keys: Row,
    accumulators: Vec<Accumulator>,
    /// The values that each distinct aggregate has counted, one optional set
    /// per aggregate.
    seen: Vec<Option<HashSet<Vec<u8>>>>,
}

/// Everything one segment's positional fold needs, without a borrow of the
/// operator.
///
/// The fold itself is a pure function of the segment's bytes and this shape, so
/// it can run on any thread. A grouped aggregate over a segmented collection
/// walks every segment in turn — a hundred of them for 200 000 rows — and that
/// walk was the one part of the aggregate still done on a single thread while
/// the scan beside it used eight.
#[derive(Clone)]
struct PositionalSpec {
    /// The field id and declared type of the group key.
    key_id: u16,
    key_type: DataType,
    /// One fold per aggregate, in statement order.
    folds: Vec<FoldSpec>,
}

/// One aggregate's fold and the column it reads.
#[derive(Clone, Copy)]
struct FoldSpec {
    fold: crate::group_by::Fold,
    /// The field id of the argument, or `None` for `count()` of the rows.
    field: Option<u16>,
}

/// Fold a slice of segments through the positional table, on whatever thread
/// calls it.
fn fold_segments(
    spec: &PositionalSpec,
    layout: &columnar::Layout<'_>,
    engine: &dyn Store,
    budget: &Budget,
    keys: &[Vec<u8>],
    touched: Option<&crate::columnar::MutationStamp>,
) -> SpydResult<Option<FoldedShare>> {
    let mut folded = Vec::with_capacity(keys.len());
    let mut skipped: Vec<(u64, Vec<u8>)> = Vec::new();
    for key in keys {
        budget.check_deadline()?;
        let Some(value) = engine.get(key)? else {
            continue;
        };
        // A segment the stamp names may have superseded an ordinal, and the
        // positional fold reads **every** ordinal of a segment. Those segments
        // are left to the caller's general path, which checks each row, while
        // every other segment still folds on a worker: refusing the whole
        // statement because one segment was touched made a mutated grouping
        // *slower* on eight workers than on one.
        let number = columnar::segment_number(key)?;
        if let Some(stamp) = touched
            && stamp.touches(number)
        {
            skipped.push((number, key.clone()));
            continue;
        }
        match spec.fold(layout, &value)? {
            Some(segment) => folded.push((number, segment)),
            None => return Ok(None),
        }
    }
    Ok(Some((folded, skipped)))
}

/// What one worker's share of the positional fold produced: the segments it
/// folded, and the keys of those it left out because the mutation stamp names
/// them.
type FoldedShare = (
    Vec<(u64, crate::group_by::SegmentGroups)>,
    Vec<(u64, Vec<u8>)>,
);

impl PositionalSpec {
    /// Fold one segment through the positional table.
    ///
    /// This is [`ColumnarAggregateOperator::positional_group`] with everything
    /// it borrowed from the operator resolved into the spec, so a worker can
    /// run it. `Ok(None)` means this segment does not have the shape — a null
    /// key, a column the fast reader cannot take — and the caller must fold it
    /// the general way instead.
    fn fold(
        &self,
        layout: &columnar::Layout<'_>,
        bytes: &[u8],
    ) -> SpydResult<Option<crate::group_by::SegmentGroups>> {
        use crate::group_by::Fold;
        // One fold per aggregate, with the column each one reads. The spec is
        // already checked for shape; a column that is missing here is a
        // segment written before a field was added, and it takes the general
        // path rather than guessing.
        let mut wanted = vec![self.key_id];
        let mut folds = Vec::with_capacity(self.folds.len());
        for fold in &self.folds {
            folds.push(fold.fold);
            match fold.field {
                Some(field) => {
                    if !layout.fields.iter().any(|(id, _)| *id == field) {
                        return Ok(None);
                    }
                    wanted.push(field);
                }
                None => {
                    if fold.fold != Fold::Rows {
                        return Ok(None);
                    }
                }
            }
        }
        // The segment is verified once for the whole fold: the key and every
        // argument are columns of these same bytes.
        if let Some((actual, expected)) = columnar::segments_checksum(bytes)
            && actual != expected
        {
            return Err(SpydError::Corruption(
                "the columnar segment checksum does not match".to_owned(),
            ));
        }
        let rows = columnar::vector_row_count_verified(bytes, true)?;
        let Some(key_values) =
            columnar::integer_column_verified(bytes, self.key_id, &self.key_type, true)?
        else {
            return Ok(None);
        };
        let mut keys = Vec::with_capacity(rows);
        for value in &key_values {
            let Some(value) = value else {
                // A null key has its own group in SQL, which this fast path
                // does not model.
                return Ok(None);
            };
            keys.push(*value);
        }
        let mut arguments: Vec<Option<Vec<Option<i64>>>> = Vec::with_capacity(self.folds.len());
        for fold in &self.folds {
            let Some(field) = fold.field else {
                arguments.push(None);
                continue;
            };
            let Some((_, data_type)) = layout.fields.iter().find(|(id, _)| *id == field) else {
                return Ok(None);
            };
            match columnar::integer_column_verified(bytes, field, data_type, true)? {
                Some(values) => arguments.push(Some(values)),
                None => {
                    return Ok(None);
                }
            }
        }
        let borrowed: Vec<Option<&[Option<i64>]>> = arguments
            .iter()
            .map(|argument| argument.as_deref())
            .collect();
        Ok(Some(crate::group_by::group_segment(
            &keys, &borrowed, &folds,
        )))
    }
}

/// A global or grouped aggregate over the columns of a full columnar scan.
/// It exists only for the simple shape where every group key and aggregate
/// argument is a direct column and no field is masked. A distinct aggregate
/// that outgrows the memory budget falls back to the row aggregate, which can
/// spill.
struct ColumnarAggregateOperator<'a> {
    runtime: &'a Runtime<'a>,
    plan: &'a Plan,
    scan: &'a Scan,
    codec: RowCodec,
    predicate: Option<crate::vector::Predicate>,
    group_positions: Vec<usize>,
    group: &'a [Expr],
    sets: &'a GroupingSets,
    /// The collation of every key of the grouping, in the order of
    /// `group_positions`.
    collations: Vec<Collation>,
    /// The declared type of the positional fold's key column, resolved once.
    positional_key_type: std::cell::OnceCell<Option<DataType>>,
    aggregate_positions: Vec<Option<usize>>,
    needed: Vec<bool>,
    aggregates: &'a [Aggregate],
    segment_next: Option<Vec<u8>>,
    segment_end: Option<Vec<u8>>,
    output: VecDeque<Row>,
    fallback: Option<Box<dyn Operator + 'a>>,
    done: bool,
    held: usize,
    /// Whether every segment ordinal is live, so the visibility map is not
    /// needed.
    append_only: bool,
}

impl<'a> ColumnarAggregateOperator<'a> {
    fn try_open(
        input: &'a Plan,
        group: &'a [Expr],
        sets: &'a GroupingSets,
        aggregates: &'a [Aggregate],
        runtime: &'a Runtime<'a>,
    ) -> SpydResult<Option<ColumnarAggregateOperator<'a>>> {
        let Plan::Scan(scan) = input else {
            return Ok(None);
        };
        // The columnar path groups by every key at once and holds one row per
        // group. A grouping of several sets, or of one set that leaves keys
        // out, reads the generic row path, which fills the keys that a set
        // omits with null.
        if !matches!(sets, GroupingSets::All) {
            return Ok(None);
        }
        if !scan.collection.can_scan_segments()
            || !matches!(scan.access, Access::Full)
            || scan.security_filter.is_some()
            || !scan.masks.is_empty()
            || !scan.audit_rules.is_empty()
            || !scan.collection.downsample.is_empty()
            || !runtime.columnar_vectorized
        {
            return Ok(None);
        }
        let mut group_positions = Vec::with_capacity(group.len());
        let mut collations = Vec::with_capacity(group.len());
        for expr in group {
            let Expr::Column { position, .. } = expr else {
                return Ok(None);
            };
            group_positions.push(*position);
            collations.push(expr.collation());
        }
        let mut aggregate_positions = Vec::with_capacity(aggregates.len());
        for aggregate in aggregates {
            if matches!(
                aggregate.kind,
                AggregateKind::UserDefined | AggregateKind::MlTrain { .. }
            ) {
                return Ok(None);
            }
            match &aggregate.argument {
                Some(Expr::Column { position, .. }) => aggregate_positions.push(Some(*position)),
                None => aggregate_positions.push(None),
                Some(_) => return Ok(None),
            }
        }
        let predicate = match &scan.filter {
            Some(filter) => match crate::vector::compile(filter, &[], &runtime.context) {
                Some(predicate) => Some(predicate),
                None => return Ok(None),
            },
            None => None,
        };
        let codec = RowCodec::new(Arc::clone(&scan.collection))
            .with_keyring(runtime.keyring.clone())
            .with_tenant(runtime.tenant);
        let prefix = columnar::collection_prefix(codec.tenant(), scan.collection.id);
        let end = prefix_end(&prefix);
        let mut needed = vec![false; scan.columns.len()];
        for position in &group_positions {
            needed[*position] = true;
        }
        for position in aggregate_positions.iter().flatten() {
            needed[*position] = true;
        }
        if let Some(filter) = &scan.filter {
            filter.columns(&mut Vec::new());
            let mut columns = Vec::new();
            filter.columns(&mut columns);
            for position in columns {
                if let Some(needed) = needed.get_mut(position) {
                    *needed = true;
                }
            }
        }
        // The primary key is always decoded: a collection that has been updated
        // or deleted proves an ordinal live by rebuilding its row key, which
        // reads the key columns whether a filter exists or not. Marking them
        // only under a filter left that check indexing an empty column.
        for position in &codec.key {
            needed[*position] = true;
        }
        let append_only = columnar_is_append_only(&codec, runtime.engine)?;
        Ok(Some(ColumnarAggregateOperator {
            runtime,
            plan: input,
            scan,
            codec,
            predicate,
            group_positions,
            group,
            sets,
            collations,
            positional_key_type: std::cell::OnceCell::new(),
            aggregate_positions,
            needed,
            aggregates,
            segment_next: Some(prefix),
            segment_end: end,
            output: VecDeque::new(),
            fallback: None,
            done: false,
            held: 0,
            append_only,
        }))
    }

    fn run(&mut self) -> SpydResult<()> {
        if self.done {
            return Ok(());
        }
        // A grouped aggregate over a segmented collection is a walk of every
        // segment, and that walk used one thread while the scan beside it used
        // eight. The positional fold is a pure function of a segment's bytes, so
        // it splits; when the shape has no positional fold, the walk below
        // stays as it was.
        if self.fold_positional_parallel(self.runtime.parallelism)? {
            return Ok(());
        }
        let mut groups: Vec<ColumnarGroup> = Vec::new();
        let mut index: GroupIndex = GroupIndex::default();
        if self.group_positions.is_empty() {
            groups.push(self.new_group(Vec::new()));
        }
        // The segments a write has superseded an ordinal in. A segment the
        // stamp does not name is the rows it was written as, so with a stamp the
        // walk of every row key is not needed at all: the few touched segments
        // prove their ordinals live by rebuilding each row key.
        let touched = if self.append_only || self.scan.filter.is_some() {
            None
        } else {
            crate::columnar::MutationStamp::read(
                self.runtime.engine,
                self.runtime.tenant,
                self.scan.collection.id,
            )?
        };
        // The map is only needed when an ordinal can have been superseded and
        // no stamp says which segments did.
        let visible = if self.append_only || self.scan.filter.is_some() || touched.is_some() {
            None
        } else {
            Some(pointer_map(&self.codec, self.runtime.engine)?)
        };
        while let Some(start) = self.segment_next.take() {
            let batch = self.runtime.engine.scan_keys_batch(
                &start,
                self.segment_end.as_deref(),
                SEGMENT_BATCH,
            )?;
            self.segment_next = batch.resume;
            let layout = self.codec.columnar_layout();
            for key in batch.keys {
                let segment = columnar::segment_number(&key)?;
                if let Some(filter) = &self.scan.filter
                    && self.runtime.columnar_zone_maps
                    && self.scan.security_filter.is_none()
                    && self.scan.audit_rules.is_empty()
                {
                    let stats_key =
                        columnar::stats_key(self.codec.tenant(), self.scan.collection.id, segment);
                    if let Some(stats) = self.runtime.engine.get(&stats_key)?
                        && let Ok(stats) = columnar::decode_stats(&layout, &stats)
                        && crate::zonemap::can_skip(
                            filter,
                            &stats,
                            layout.fields,
                            &vec![false; layout.fields.len()],
                            &self.runtime.context,
                        )?
                    {
                        continue;
                    }
                }
                let Some(value) = self.runtime.engine.get(&key)? else {
                    continue;
                };
                // A global aggregate with no predicate and no distinct set
                // folds the encoded column directly, without building a
                // `Value` per cell. The shape is checked once per segment, and
                // a column the vector path cannot read falls through to the
                // general decoder below.
                // The vector path folds every segment row, so it is only
                // sound when every ordinal of the segment is live: an
                // append-only collection has no dead ordinal by definition,
                // and a collection with a mutation counter keeps the general
                // path, whose mask checks each row's pointer.
                if self.append_only
                    && self.group_positions.is_empty()
                    && self.scan.filter.is_none()
                    && self.aggregates.iter().all(|aggregate| !aggregate.distinct)
                    && let Some(partials) = self.vector_partials(&layout, &value)?
                {
                    // A global aggregate has one group, and that group holds
                    // one accumulator per aggregate: the aggregate's index is
                    // the accumulator's index, not a group's.
                    let group = &mut groups[0];
                    for (position, partial) in partials.into_iter().enumerate() {
                        let aggregate = &self.aggregates[position];
                        let Some(accumulator) = accumulator_for(partial, aggregate) else {
                            return Err(SpydError::Internal(
                                "a vector partial has no accumulator".to_owned(),
                            ));
                        };
                        group.accumulators[position].merge(
                            accumulator,
                            aggregate,
                            aggregate
                                .argument
                                .as_ref()
                                .map_or(Collation::Binary, Expr::collation),
                            self.runtime.context.now,
                        )?;
                    }
                    continue;
                }
                // A single whole-number key groups through a positional
                // table rather than a hash probe per row, which is the shape
                // an analytical grouping almost always has.
                // The fold reads **every** ordinal of the segment, so it is
                // only sound where every one is the row it was written as: an
                // append-only collection, or a segment the mutation stamp does
                // not name.
                let clean = self.append_only
                    || touched
                        .as_ref()
                        .is_some_and(|stamp| !stamp.touches(segment));
                if clean
                    && self.scan.filter.is_none()
                    && let Some(segment) = self.positional_group(&layout, &value)?
                {
                    let mut held = self.held;
                    self.merge_positional(segment, &mut groups, &mut index, &mut held)?;
                    self.held = held;
                    continue;
                }
                // A grouped aggregate whose keys and arguments are all whole
                // numbers folds out of the encoded columns directly: the only
                // per-row work is a hash lookup on the encoded key and one
                // addition per accumulator.
                if clean && self.scan.filter.is_none() && {
                    // The group vector and its index are borrowed by the
                    // fold, and the bytes budget lives beside them.
                    let mut held = self.held;
                    let folded = self.vector_grouped_segment(
                        &layout,
                        &value,
                        &mut groups,
                        &mut index,
                        &mut held,
                    )?;
                    self.held = held;
                    folded
                } {
                    continue;
                }
                let decoded = columnar::decode_batch_selected(&layout, &value, Some(&self.needed))?;
                let truth = self
                    .predicate
                    .as_ref()
                    .map(|predicate| predicate.evaluate(&decoded));
                if self.group_positions.is_empty()
                    && self.aggregates.iter().all(|aggregate| !aggregate.distinct)
                {
                    // A global aggregate does not depend on the order of its
                    // rows, so it can read a whole column at a time. The mask
                    // carries the predicate and the pointer check, and every
                    // kernel then skips a null or a dead row for one byte.
                    let mut mask = vec![0u8; decoded.row_count];
                    let mut any = false;
                    for (ordinal, live) in mask.iter_mut().enumerate() {
                        self.runtime.budget.check_deadline_every(ordinal)?;
                        if truth.as_ref().is_some_and(|truth| truth.yes[ordinal] == 0) {
                            continue;
                        }
                        if self.append_only
                            || touched
                                .as_ref()
                                .is_some_and(|stamp| !stamp.touches(segment))
                        {
                            // Nothing has superseded an ordinal of this
                            // segment, so every one is live. The stamp is what
                            // makes that true for a segment a *different* write
                            // touched.
                        } else if let Some(map) = &visible {
                            if !pointer_live(map, segment, ordinal as u32) {
                                continue;
                            }
                        } else {
                            let mut key_row = vec![Value::Null; self.codec.fields.len()];
                            for position in &self.codec.key {
                                key_row[*position] = decoded.columns[*position][ordinal].clone();
                            }
                            let row_key = self.codec.row_key(&key_row)?;
                            let pointer = columnar::encode_pointer(columnar::Pointer {
                                segment,
                                ordinal: ordinal as u32,
                            });
                            if self.runtime.engine.get(&row_key)?.as_deref()
                                != Some(pointer.as_slice())
                            {
                                continue;
                            }
                        }
                        *live = 1;
                        any = true;
                    }
                    if any {
                        self.accumulate_segment(&decoded, &mask, &mut groups[0])?;
                    }
                    continue;
                }
                for ordinal in 0..decoded.row_count {
                    self.runtime.budget.check_deadline_every(ordinal)?;
                    if truth.as_ref().is_some_and(|truth| truth.yes[ordinal] == 0) {
                        continue;
                    }
                    if self.append_only
                        || touched
                            .as_ref()
                            .is_some_and(|stamp| !stamp.touches(segment))
                    {
                        // See the mask loop above: every ordinal is live.
                    } else if let Some(map) = &visible {
                        if !pointer_live(map, segment, ordinal as u32) {
                            continue;
                        }
                    } else {
                        let mut key_row = vec![Value::Null; self.codec.fields.len()];
                        for position in &self.codec.key {
                            key_row[*position] = decoded.columns[*position][ordinal].clone();
                        }
                        let row_key = self.codec.row_key(&key_row)?;
                        let pointer = columnar::encode_pointer(columnar::Pointer {
                            segment,
                            ordinal: ordinal as u32,
                        });
                        if self.runtime.engine.get(&row_key)?.as_deref() != Some(pointer.as_slice())
                        {
                            continue;
                        }
                    }
                    // The group key is built from a borrow of the decoded
                    // column, and the row of keys is only built when the
                    // group is new: a scan of a grouped aggregate touches one
                    // key per row, and cloning every key value for every row
                    // was a heap allocation per row.
                    let mut encoded = Vec::new();
                    for (slot, position) in self.group_positions.iter().enumerate() {
                        group_key_with(
                            &mut encoded,
                            &decoded.columns[*position][ordinal],
                            self.collations[slot],
                        );
                    }
                    let slot = match index.get(&encoded) {
                        Some(&slot) => slot,
                        None if self.group_positions.is_empty() => 0,
                        None => {
                            // The keys of a new group are cloned once here,
                            // which is one allocation per group rather than
                            // one per row.
                            let keys: Row = self
                                .group_positions
                                .iter()
                                .map(|position| decoded.columns[*position][ordinal].clone())
                                .collect();
                            let size = encoded.len()
                                + row_size(&keys)
                                + 64 * self.aggregates.len()
                                + sketches_bytes(self.aggregates);
                            if let Err(error) = self.runtime.budget.take(size) {
                                if matches!(
                                    &error,
                                    SpydError::Query(QueryError::ResourceBudgetExceeded(_))
                                ) && self.aggregates.iter().any(|aggregate| aggregate.distinct)
                                {
                                    self.start_fallback()?;
                                    return Ok(());
                                }
                                return Err(error);
                            }
                            self.held += size;
                            groups.push(self.new_group(keys));
                            index.insert(encoded, groups.len() - 1);
                            groups.len() - 1
                        }
                    };
                    let group = &mut groups[slot];
                    for (position, aggregate) in self.aggregates.iter().enumerate() {
                        let value = self.aggregate_positions[position]
                            .map(|position| decoded.columns[position][ordinal].clone());
                        let collation = aggregate
                            .argument
                            .as_ref()
                            .map_or(Collation::Binary, Expr::collation);
                        if let Some(seen) = &mut group.seen[position]
                            && let Some(value) = value.as_ref()
                        {
                            if matches!(value, Value::Null) {
                                continue;
                            }
                            let mut distinct = Vec::new();
                            group_key_with(&mut distinct, value, collation);
                            if seen.contains(&distinct) {
                                continue;
                            }
                            let size = distinct.len() + 48;
                            if let Err(error) = self.runtime.budget.take(size) {
                                if matches!(
                                    &error,
                                    SpydError::Query(QueryError::ResourceBudgetExceeded(_))
                                ) {
                                    self.start_fallback()?;
                                    return Ok(());
                                }
                                return Err(error);
                            }
                            self.held += size;
                            seen.insert(distinct);
                        }
                        group.accumulators[position].add(
                            aggregate,
                            collation,
                            value.as_ref(),
                            self.runtime.context.now,
                        )?;
                    }
                }
            }
        }
        for group in groups {
            let mut row = group.keys;
            for (accumulator, aggregate) in group.accumulators.into_iter().zip(self.aggregates) {
                row.push(accumulator.finish(aggregate, self.runtime.context.now)?);
            }
            self.output.push_back(row);
        }
        self.done = true;
        Ok(())
    }

    /// The positional spec of this aggregate, when its shape has one.
    ///
    /// Resolved once per statement: the key's type, the sort key, and the fold
    /// of every aggregate are the same for every segment, and deriving them per
    /// segment walked the collection's live fields a hundred times.
    fn positional_spec(&self) -> Option<PositionalSpec> {
        use crate::group_by::Fold;
        if self.group_positions.len() != 1
            || self.aggregates.iter().any(|aggregate| aggregate.distinct)
            || !self.collations[0].is_key_capable()
        {
            return None;
        }
        let key_position = self.group_positions[0];
        let field_id = *self.scan.field_ids.get(key_position)?;
        let key_type = self
            .scan
            .collection
            .live_fields()
            .nth(self.field_position_of(key_position))
            .map(|field| field.data_type.clone())?;
        if !matches!(
            key_type,
            DataType::I8
                | DataType::I16
                | DataType::I32
                | DataType::I64
                | DataType::U8
                | DataType::U16
                | DataType::U32
                | DataType::U64
        ) {
            return None;
        }
        let mut folds = Vec::with_capacity(self.aggregates.len());
        for (position, aggregate) in self.aggregates.iter().enumerate() {
            let fold = match aggregate.kind.exact() {
                Some(AggregateFunction::Count) if self.aggregate_positions[position].is_none() => {
                    Fold::Rows
                }
                Some(AggregateFunction::Count) => Fold::Count,
                Some(AggregateFunction::Sum) => Fold::Sum,
                Some(AggregateFunction::Min) => Fold::Min,
                Some(AggregateFunction::Max) => Fold::Max,
                _ => return None,
            };
            let field = match self.aggregate_positions[position] {
                Some(column_position) => {
                    let field_id = *self.scan.field_ids.get(column_position)?;
                    let data_type = self
                        .scan
                        .collection
                        .live_fields()
                        .nth(self.field_position_of(column_position))
                        .map(|field| field.data_type.clone())?;
                    // The fold reads the column as whole numbers, so an
                    // aggregate the encoded reader cannot answer has no
                    // positional spec at all.
                    if !matches!(
                        data_type,
                        DataType::I8
                            | DataType::I16
                            | DataType::I32
                            | DataType::I64
                            | DataType::U8
                            | DataType::U16
                            | DataType::U32
                            | DataType::U64
                    ) {
                        return None;
                    }
                    Some(field_id)
                }
                None => None,
            };
            folds.push(FoldSpec { fold, field });
        }
        Some(PositionalSpec {
            key_id: field_id,
            key_type,
            folds,
        })
    }

    /// Fold every segment of the collection across workers, through the
    /// positional table.
    ///
    /// A grouped aggregate improved by nothing but its own fold is still read
    /// on one thread: 200 000 rows are a hundred segments, and the scan beside
    /// the aggregate splits the same hundred across eight workers. Each worker
    /// folds its own segments and the partials are merged in segment order, so
    /// the answer does not depend on how the work was cut.
    ///
    /// Returns `false` when the shape has no positional fold or any segment
    /// fails it; the caller then takes the general path, having consumed
    /// nothing and merged nothing.
    fn fold_positional_parallel(&mut self, workers: usize) -> SpydResult<bool> {
        if workers <= 1 || self.scan.filter.is_some() {
            return Ok(false);
        }
        // A mutated collection folds the same way, with the stamp telling each
        // worker which segments owe the per-ordinal proof. Refusing them all
        // cost the aggregate its parallelism entirely: after one delete, eight
        // workers gave 6.02 ms against 6.07 on one, where the append-only
        // collection answers in 1.56.
        let touched = if self.append_only {
            None
        } else {
            crate::columnar::MutationStamp::read(
                self.runtime.engine,
                self.runtime.tenant,
                self.scan.collection.id,
            )?
        };
        let Some(spec) = self.positional_spec() else {
            return Ok(false);
        };
        // Every segment key of the collection, read once on this thread. The
        // keys are what the split is over; each worker reads its own bytes, so
        // the store read is spread the same way the fold is.
        let mut keys: Vec<Vec<u8>> = Vec::new();
        let mut next = self.segment_next.clone();
        while let Some(start) = next {
            let batch = self.runtime.engine.scan_keys_batch(
                &start,
                self.segment_end.as_deref(),
                SEGMENT_BATCH,
            )?;
            next = batch.resume;
            keys.extend(batch.keys);
        }
        if keys.len() <= 1 {
            return Ok(false);
        }
        let layout = self.codec.columnar_layout();
        let chunk = keys.len().div_ceil(workers);
        let engine = self.runtime.engine;
        let budget = self.runtime.budget;
        // Each worker folds its own slice into its own `SegmentGroups`s. A
        // worker that cannot start is folded on this thread afterwards, so a
        // host under load slows the query rather than failing it.
        let slices: Vec<Vec<Vec<u8>>> = keys.chunks(chunk).map(<[Vec<u8>]>::to_vec).collect();
        let mut unspawned: Vec<Vec<Vec<u8>>> = Vec::new();
        let results: Vec<SpydResult<Option<FoldedShare>>> = {
            std::thread::scope(|scope| {
                let mut handles = Vec::with_capacity(slices.len());
                let touched = touched.as_ref();
                for (index, slice) in slices.into_iter().enumerate() {
                    let spec = spec.clone();
                    let layout = &layout;
                    let own = slice.clone();
                    let spawned = std::thread::Builder::new()
                        .name(format!("spyd-columnar-group-{index}"))
                        .stack_size(2 * 1024 * 1024)
                        .spawn_scoped(scope, move || {
                            fold_segments(&spec, layout, engine, budget, &own, touched)
                        });
                    match spawned {
                        Ok(handle) => handles.push(handle),
                        Err(_) => unspawned.push(slice),
                    }
                }
                let mut results: Vec<SpydResult<Option<FoldedShare>>> = handles
                    .into_iter()
                    .map(|handle| match handle.join() {
                        Ok(result) => result,
                        Err(_) => Err(SpydError::Internal(
                            "a worker of a grouped aggregate panicked".to_owned(),
                        )),
                    })
                    .collect();
                for slice in unspawned {
                    results.push(fold_segments(
                        &spec, &layout, engine, budget, &slice, touched,
                    ));
                }
                results
            })
        };
        // A single segment that the positional table cannot fold retires the
        // whole fast path: the general walk has to read every segment anyway,
        // and a partial answer would be wrong rather than slow.
        // Every folded segment and every skipped one, keyed by the number the
        // collection stores it under. Sorting by that number is what makes the
        // answer's order match the one-thread answer: a group keeps the slot it
        // was first seen in, and first-seen is storage order.
        let mut parts: Vec<(u64, Option<crate::group_by::SegmentGroups>)> = Vec::new();
        let mut skipped: Vec<(u64, Vec<u8>)> = Vec::new();
        for result in results {
            match result? {
                Some((segments, own_skipped)) => {
                    for (number, segment) in segments {
                        parts.push((number, Some(segment)));
                    }
                    skipped.extend(own_skipped);
                }
                None => {
                    return Ok(false);
                }
            }
        }
        parts.sort_by_key(|(number, _)| *number);
        skipped.sort_by_key(|(number, _)| *number);
        let mut groups: Vec<ColumnarGroup> = Vec::new();
        let mut index: GroupIndex = GroupIndex::default();
        if self.group_positions.is_empty() {
            groups.push(self.new_group(Vec::new()));
        }
        let mut held = self.held;
        // A segment the mutation stamp names was left out of the fold, because
        // the positional table reads every ordinal of a segment. It is folded
        // through the general path that proves each ordinal live, and both
        // kinds of segment are then merged in storage order, so a group's slot
        // is the same however the work was cut.
        let mut skipped = skipped.into_iter();
        let mut next_skipped = skipped.next();
        for (number, segment) in parts {
            while let Some((skipped_number, key)) = next_skipped.take() {
                if skipped_number >= number {
                    next_skipped = Some((skipped_number, key));
                    break;
                }
                self.fold_skipped_segments(vec![key], &mut groups, &mut index, &mut held)?;
            }
            if let Some(segment) = segment {
                self.merge_positional(segment, &mut groups, &mut index, &mut held)?;
            }
        }
        for (_, key) in skipped {
            self.fold_skipped_segments(vec![key], &mut groups, &mut index, &mut held)?;
        }
        self.held = held;
        // The walk above consumed every segment key, so the general loop has
        // nothing left to read.
        self.segment_next = None;
        for group in groups {
            let mut row = group.keys;
            for (accumulator, aggregate) in group.accumulators.into_iter().zip(self.aggregates) {
                row.push(accumulator.finish(aggregate, self.runtime.context.now)?);
            }
            self.output.push_back(row);
        }
        self.done = true;
        Ok(true)
    }

    /// Fold the segments the parallel fold left out, one row at a time.
    ///
    /// A segment the mutation stamp names may have a superseded ordinal, and
    /// the positional fold reads every ordinal of a segment, so those segments
    /// are folded here instead — the same per-row path the sequential operator
    /// takes, which rebuilds each row's key and requires its pointer to be that
    /// very ordinal. Usually this is one or two segments of a hundred.
    fn fold_skipped_segments(
        &self,
        skipped: Vec<Vec<u8>>,
        groups: &mut Vec<ColumnarGroup>,
        index: &mut GroupIndex,
        held: &mut usize,
    ) -> SpydResult<()> {
        let layout = self.codec.columnar_layout();
        for key in skipped {
            self.runtime.budget.check_deadline()?;
            let segment = columnar::segment_number(&key)?;
            let Some(value) = self.runtime.engine.get(&key)? else {
                continue;
            };
            let decoded = columnar::decode_batch_selected(&layout, &value, Some(&self.needed))?;
            for ordinal in 0..decoded.row_count {
                self.runtime.budget.check_deadline_every(ordinal)?;
                // The proof: this ordinal is live while its own key still
                // points at it.
                let mut key_row = vec![Value::Null; self.codec.fields.len()];
                for position in &self.codec.key {
                    key_row[*position] = decoded.columns[*position][ordinal].clone();
                }
                let row_key = self.codec.row_key(&key_row)?;
                let pointer = columnar::encode_pointer(columnar::Pointer {
                    segment,
                    ordinal: ordinal as u32,
                });
                if self.runtime.engine.get(&row_key)?.as_deref() != Some(pointer.as_slice()) {
                    continue;
                }
                let mut encoded = Vec::new();
                for (slot, position) in self.group_positions.iter().enumerate() {
                    group_key_with(
                        &mut encoded,
                        &decoded.columns[*position][ordinal],
                        self.collations[slot],
                    );
                }
                let slot = match index.get(&encoded) {
                    Some(&slot) => slot,
                    None => {
                        let keys: Row = self
                            .group_positions
                            .iter()
                            .map(|position| decoded.columns[*position][ordinal].clone())
                            .collect();
                        let size = encoded.len()
                            + row_size(&keys)
                            + 64 * self.aggregates.len()
                            + sketches_bytes(self.aggregates);
                        self.runtime.budget.take(size)?;
                        *held += size;
                        groups.push(self.new_group(keys));
                        index.insert(encoded.clone(), groups.len() - 1);
                        groups.len() - 1
                    }
                };
                let group = &mut groups[slot];
                for (position, aggregate) in self.aggregates.iter().enumerate() {
                    let value = self.aggregate_positions[position]
                        .map(|position| decoded.columns[position][ordinal].clone());
                    let collation = aggregate
                        .argument
                        .as_ref()
                        .map_or(Collation::Binary, Expr::collation);
                    group.accumulators[position].add(
                        aggregate,
                        collation,
                        value.as_ref(),
                        self.runtime.context.now,
                    )?;
                }
            }
        }
        Ok(())
    }

    fn new_group(&self, keys: Row) -> ColumnarGroup {
        ColumnarGroup {
            keys,
            accumulators: self.aggregates.iter().map(Accumulator::new).collect(),
            seen: self
                .aggregates
                .iter()
                .map(|aggregate| aggregate.distinct.then(HashSet::new))
                .collect(),
        }
    }

    /// Re-run the grouping through the row operator when a distinct set does
    /// not fit. The row path owns the same scan and can spill its groups.
    fn start_fallback(&mut self) -> SpydResult<()> {
        self.runtime.budget.give_back(self.held);
        self.held = 0;
        self.output.clear();
        let input = open(self.plan, self.runtime)?;
        self.fallback = Some(Box::new(AggregateOperator {
            input: Some(input),
            group: self.group,
            collations: self.collations.clone(),
            sets: self.sets,
            aggregates: self.aggregates,
            runtime: self.runtime,
            output: VecDeque::new(),
            held: 0,
            spill: None,
            runs: Vec::new(),
            partials: Vec::new(),
            folded_rows: 0,
        }));
        self.done = true;
        Ok(())
    }

    /// Add one segment to the only group of a global aggregate.
    ///
    /// The kernels read a whole column, so they need the same visibility
    /// decision for every row up front; the caller passes it as `mask`. A
    /// kernel that cannot read a column exactly keeps that aggregate on the
    /// row accumulator, one value at a time, exactly like the row aggregate:
    /// a non-numeric column, an integer total that leaves the accumulator, or
    /// a float sum whose lane order could change a rounded answer.
    fn accumulate_segment(
        &self,
        decoded: &columnar::DecodedSegment,
        mask: &[u8],
        group: &mut ColumnarGroup,
    ) -> SpydResult<()> {
        let mut partials = Vec::with_capacity(self.aggregates.len());
        for (position, aggregate) in self.aggregates.iter().enumerate() {
            let count_before = match &group.accumulators[position] {
                Accumulator::Float { count, .. } => *count,
                _ => 0,
            };
            partials.push(self.kernel_partial(decoded, mask, position, aggregate, count_before));
        }
        for (position, aggregate) in self.aggregates.iter().enumerate() {
            let collation = aggregate
                .argument
                .as_ref()
                .map_or(Collation::Binary, Expr::collation);
            match partials[position].take() {
                Some(partial) => {
                    group.accumulators[position].merge(
                        partial,
                        aggregate,
                        collation,
                        self.runtime.context.now,
                    )?;
                }
                None => {
                    let Some(column) = self.aggregate_positions[position]
                        .and_then(|position| decoded.columns.get(position))
                    else {
                        continue;
                    };
                    for (value, live) in column.iter().zip(mask) {
                        if *live == 0 {
                            continue;
                        }
                        self.runtime.budget.check_deadline()?;
                        group.accumulators[position].add(
                            aggregate,
                            collation,
                            Some(value),
                            self.runtime.context.now,
                        )?;
                    }
                }
            }
        }
        Ok(())
    }

    /// The partial accumulator of one aggregate over one segment, or `None`
    /// when the column has to go through the row accumulator, one value at a
    /// time.
    /// Merge the segment groups that [`positional_group`] produced into the
    /// statement's own groups.
    ///
    /// The key of a group is the `i64` the positional table grouped by, so the
    /// index is keyed by those bytes once per *group* rather than once per row.
    fn merge_positional(
        &self,
        segment: crate::group_by::SegmentGroups,
        groups: &mut Vec<ColumnarGroup>,
        index: &mut GroupIndex,
        held: &mut usize,
    ) -> SpydResult<()> {
        use crate::group_by::Fold;
        // The key column's declared type decides how the `i64` the positional
        // table grouped by is turned back into the `Value` a group stores.
        // Resolving it walks the collection's live fields, which is the same
        // answer for every segment of a statement, so it is resolved once.
        let key_type = self.positional_key_type.get_or_init(|| {
            self.scan
                .collection
                .live_fields()
                .nth(self.field_position_of(self.group_positions[0]))
                .map(|field| field.data_type.clone())
        });
        // The fold of each aggregate, and the buffer its key is encoded into,
        // do not depend on the group: resolving them per group re-derived the
        // same answer and allocated the same `Vec` 6 400 times for a 64-key
        // grouping over a hundred segments.
        let folds: Vec<Fold> = self
            .aggregates
            .iter()
            .enumerate()
            .map(|(position, aggregate)| match aggregate.kind.exact() {
                Some(AggregateFunction::Count) if self.aggregate_positions[position].is_none() => {
                    Fold::Rows
                }
                Some(AggregateFunction::Count) => Fold::Count,
                Some(AggregateFunction::Sum) => Fold::Sum,
                Some(AggregateFunction::Min) => Fold::Min,
                Some(AggregateFunction::Max) => Fold::Max,
                _ => Fold::Rows,
            })
            .collect();
        let mut encoded = Vec::with_capacity(16);
        for position in 0..segment.keys.len() {
            // The fold is read straight out of the flat columns. Building a
            // `GroupFold` per group would allocate three `Vec`s for it, which
            // is the allocation the flat layout exists to remove: a thousand
            // groups over a hundred segments is 300 000 allocations.
            let group_rows = segment.rows[position];
            let key = segment.keys[position];
            let Some(key_type) = key_type.as_ref() else {
                return Ok(());
            };
            // The encoded key is what the statement's index uses, so it is
            // built the same way the general path builds it: a group key of
            // one value, under the key's own collation.
            let value = i64_to_value(key, key_type);
            encoded.clear();
            group_key_with(&mut encoded, &value, self.collations[0]);
            let slot = match index.get(&encoded) {
                Some(&slot) => slot,
                None => {
                    let keys: Row = vec![value.clone()];
                    let size = encoded.len()
                        + row_size(&keys)
                        + 64 * self.aggregates.len()
                        + sketches_bytes(self.aggregates);
                    self.runtime.budget.take(size)?;
                    *held += size;
                    groups.push(self.new_group(keys));
                    // The index keeps a copy: the buffer is reused for the
                    // next group, and only a new group pays for its key.
                    index.insert(encoded.clone(), groups.len() - 1);
                    groups.len() - 1
                }
            };
            let target = &mut groups[slot];
            for (aggregate_position, fold) in folds.iter().enumerate() {
                let fold = *fold;
                let aggregate = &self.aggregates[aggregate_position];
                let accumulator = &mut target.accumulators[aggregate_position];
                match (fold, accumulator) {
                    (Fold::Rows | Fold::Count, Accumulator::Count(count)) => {
                        *count = count.saturating_add(if fold == Fold::Rows {
                            group_rows
                        } else {
                            segment.counts[aggregate_position][position]
                        });
                    }
                    (Fold::Sum, Accumulator::Exact { sum, count, .. }) => {
                        *sum = sum.saturating_add(segment.sums[aggregate_position][position]);
                        *count = count.saturating_add(segment.counts[aggregate_position][position]);
                    }
                    (Fold::Sum, Accumulator::Float { sum, count }) => {
                        *sum += segment.sums[aggregate_position][position] as f64;
                        *count = count.saturating_add(segment.counts[aggregate_position][position]);
                    }
                    (Fold::Min, Accumulator::Extreme(current)) => {
                        if let Some(value) = segment.extremes[aggregate_position][position].0 {
                            let candidate = i64_to_value(value, &aggregate.output);
                            let take = current.as_ref().is_none_or(|existing| {
                                crate::types::compare(&candidate, existing)
                                    == Some(std::cmp::Ordering::Less)
                            });
                            if take {
                                *current = Some(candidate);
                            }
                        }
                    }
                    (Fold::Max, Accumulator::Extreme(current)) => {
                        if let Some(value) = segment.extremes[aggregate_position][position].1 {
                            let candidate = i64_to_value(value, &aggregate.output);
                            let take = current.as_ref().is_none_or(|existing| {
                                crate::types::compare(&candidate, existing)
                                    == Some(std::cmp::Ordering::Greater)
                            });
                            if take {
                                *current = Some(candidate);
                            }
                        }
                    }
                    _ => {}
                }
            }
        }
        Ok(())
    }

    /// The position of a scan column in the collection's live fields.
    fn field_position_of(&self, position: usize) -> usize {
        let id = self.scan.field_ids[position];
        self.scan
            .collection
            .live_fields()
            .position(|field| field.id == id)
            .unwrap_or(position)
    }

    /// Group one segment by a single whole-number key with a positional table
    /// instead of a hash probe per row.
    ///
    /// This is the shape an analytical grouping almost always has: one integer
    /// key. The key column resolves to a group through an array indexed by the
    /// key's rank, so the per-row work is one array read rather than encoding
    /// the key into bytes and hashing it. The answer is the groups of the
    /// segment, which the caller merges into its own.
    ///
    /// Returns `None` when the shape is not this one: a null key, more than
    /// one key column, a key that is not a whole number, or an aggregate the
    /// fold does not compute.
    fn positional_group(
        &self,
        layout: &columnar::Layout<'_>,
        bytes: &[u8],
    ) -> SpydResult<Option<crate::group_by::SegmentGroups>> {
        use crate::group_by::Fold;
        if self.group_positions.len() != 1
            || self.aggregates.iter().any(|aggregate| aggregate.distinct)
            || !self.collations[0].is_key_capable()
        {
            return Ok(None);
        }
        let key_position = self.group_positions[0];
        let Some((key_id, key_type)) = layout.fields.get(key_position) else {
            return Ok(None);
        };
        if !matches!(
            key_type,
            DataType::I8
                | DataType::I16
                | DataType::I32
                | DataType::I64
                | DataType::U8
                | DataType::U16
                | DataType::U32
                | DataType::U64
        ) {
            return Ok(None);
        }
        // One fold per aggregate, with the column each one reads.
        let mut folds = Vec::with_capacity(self.aggregates.len());
        let mut wanted = vec![*key_id];
        for (position, aggregate) in self.aggregates.iter().enumerate() {
            let fold = match aggregate.kind.exact() {
                Some(AggregateFunction::Count) if self.aggregate_positions[position].is_none() => {
                    Fold::Rows
                }
                Some(AggregateFunction::Count) => Fold::Count,
                Some(AggregateFunction::Sum) => Fold::Sum,
                Some(AggregateFunction::Min) => Fold::Min,
                Some(AggregateFunction::Max) => Fold::Max,
                _ => return Ok(None),
            };
            if let Some(column_position) = self.aggregate_positions[position] {
                let Some((id, data_type)) = layout.fields.get(column_position) else {
                    return Ok(None);
                };
                if kernel_for(aggregate, data_type).is_none() {
                    return Ok(None);
                }
                wanted.push(*id);
            }
            folds.push(fold);
        }
        // The segment is verified once here rather than once per column: the
        // key and every argument are columns of these same bytes, and the
        // checksum covers all of them.
        if let Some((actual, expected)) = columnar::segments_checksum(bytes)
            && actual != expected
        {
            return Err(SpydError::Corruption(
                "the columnar segment checksum does not match".to_owned(),
            ));
        }
        // Read after the verification above, so the row count does not verify
        // the whole body a second time.
        let rows = columnar::vector_row_count_verified(bytes, true)?;

        // Each column is read as whole numbers directly: no `Value` is built
        // for a dictionary entry or a row, which is about half the cost of the
        // general column reader on a high-cardinality column.
        let Some(key_values) = columnar::integer_column_verified(bytes, *key_id, key_type, true)?
        else {
            return Ok(None);
        };
        let mut keys = Vec::with_capacity(rows);
        for value in &key_values {
            let Some(value) = value else {
                // A null key has its own group in SQL, which this fast path
                // does not model; the general grouped path handles it.
                return Ok(None);
            };
            keys.push(*value);
        }
        let mut arguments: Vec<Option<Vec<Option<i64>>>> =
            Vec::with_capacity(self.aggregates.len());
        for (position, aggregate) in self.aggregates.iter().enumerate() {
            let Some(column_position) = self.aggregate_positions[position] else {
                arguments.push(None);
                continue;
            };
            let Some((id, data_type)) = layout.fields.get(column_position) else {
                return Ok(None);
            };
            if kernel_for(aggregate, data_type).is_none() {
                return Ok(None);
            }
            match columnar::integer_column_verified(bytes, *id, data_type, true)? {
                Some(values) => arguments.push(Some(values)),
                None => return Ok(None),
            }
        }
        let borrowed: Vec<Option<&[Option<i64>]>> = arguments
            .iter()
            .map(|argument| argument.as_deref())
            .collect();
        let out = crate::group_by::group_segment(&keys, &borrowed, &folds);
        Ok(Some(out))
    }

    /// Fold one segment of a **grouped** aggregate straight out of the encoded
    /// columns.
    ///
    /// The group key and every aggregate argument are read as vectors, so the
    /// only per-row work is a hash lookup on the encoded key and one addition
    /// per accumulator. Nothing allocates a `Value` per cell.
    ///
    /// Returns `false` when the shape is not foldable: a distinct aggregate, a
    /// non-integer argument, an encrypted column, or a row group. The caller
    /// then decodes the segment and takes the general path.
    #[allow(clippy::too_many_arguments)]
    fn vector_grouped_segment(
        &self,
        layout: &columnar::Layout<'_>,
        bytes: &[u8],
        groups: &mut Vec<ColumnarGroup>,
        index: &mut GroupIndex,
        held: &mut usize,
    ) -> SpydResult<bool> {
        use crate::columnar_aggregate::Kernel;
        if self.group_positions.is_empty()
            || self.aggregates.iter().any(|aggregate| aggregate.distinct)
        {
            return Ok(false);
        }
        let mut wanted: Vec<u16> =
            Vec::with_capacity(self.group_positions.len() + self.aggregates.len());
        for position in &self.group_positions {
            let Some((id, _)) = layout.fields.get(*position) else {
                return Ok(false);
            };
            wanted.push(*id);
        }
        let mut kernels: Vec<(Kernel, Option<usize>)> = Vec::with_capacity(self.aggregates.len());
        for (position, aggregate) in self.aggregates.iter().enumerate() {
            let Some(column_position) = self.aggregate_positions[position] else {
                kernels.push((Kernel::Count, None));
                continue;
            };
            let Some((id, data_type)) = layout.fields.get(column_position) else {
                return Ok(false);
            };
            let Some(kernel) = kernel_for(aggregate, data_type) else {
                return Ok(false);
            };
            wanted.push(*id);
            kernels.push((kernel, Some(column_position)));
        }
        let columns = columnar::vector_columns(layout, bytes, &wanted)?;
        // The group keys, as one vector per key column.
        let mut key_columns = Vec::with_capacity(self.group_positions.len());
        for position in &self.group_positions {
            let Some((id, data_type)) = layout.fields.get(*position) else {
                return Ok(false);
            };
            let Some(column) = columns.get(id) else {
                return Ok(false);
            };
            key_columns.push((column, data_type));
        }
        // `vector_columns` verified this same body, so the row count does not
        // checksum it a second time.
        let rows = columnar::vector_row_count_verified(bytes, true)?;
        // The key columns stay in their vector form: a dictionary key is
        // resolved through its entry table when a new group is created, not
        // for every row.
        let key_columns_ref: Vec<(&columnar::VectorColumn, &DataType)> =
            key_columns.iter().map(|(c, t)| (*c, *t)).collect();
        // The aggregate arguments, likewise.
        let mut arguments: Vec<Option<Vec<Option<i64>>>> =
            Vec::with_capacity(self.aggregates.len());
        for (kernel, column_position) in &kernels {
            let Some(column_position) = column_position else {
                arguments.push(None);
                continue;
            };
            let Some((id, data_type)) = layout.fields.get(*column_position) else {
                return Ok(false);
            };
            let Some(column) = columns.get(id) else {
                return Ok(false);
            };
            match integer_values_of(column, data_type, rows)? {
                Some(values) => arguments.push(Some(values)),
                None => return Ok(false),
            }
            let _ = kernel;
        }
        // One key buffer for the whole segment: a fresh `Vec` per row was a
        // heap allocation per row on a path whose whole point is to avoid
        // them.
        let mut encoded: Vec<u8> = Vec::with_capacity(64);
        for ordinal in 0..rows {
            encoded.clear();
            let mut row_keys: Option<Row> = None;
            for (slot, (column, _data_type)) in key_columns_ref.iter().enumerate() {
                let Some(value) = vector_value_at(column, ordinal, _data_type) else {
                    return Ok(false);
                };
                group_key_with(&mut encoded, &value, self.collations[slot]);
                if index.get(&encoded).is_none() {
                    row_keys.get_or_insert_with(|| Vec::with_capacity(key_columns_ref.len()));
                    row_keys.as_mut().expect("just set").push(value);
                }
            }
            let slot = match index.get(&encoded) {
                Some(&slot) => slot,
                None => {
                    let keys: Row = row_keys.unwrap_or_default();
                    let size = encoded.len()
                        + row_size(&keys)
                        + 64 * self.aggregates.len()
                        + sketches_bytes(self.aggregates);
                    self.runtime.budget.take(size)?;
                    *held += size;
                    groups.push(self.new_group(keys));
                    // The index keeps a copy: the buffer is reused for the
                    // next row, and only a new group pays for its key.
                    index.insert(encoded.clone(), groups.len() - 1);
                    groups.len() - 1
                }
            };
            let group = &mut groups[slot];
            for (position, (kernel, _)) in kernels.iter().enumerate() {
                match &arguments[position] {
                    None => fold_vector(
                        &mut group.accumulators[position],
                        *kernel,
                        1,
                        1,
                        &self.aggregates[position],
                    ),
                    Some(values) => {
                        if let Some(value) = values[ordinal] {
                            fold_vector(
                                &mut group.accumulators[position],
                                *kernel,
                                value,
                                1,
                                &self.aggregates[position],
                            );
                        }
                    }
                }
            }
        }
        Ok(true)
    }

    /// The partials that one segment's columns fold to, without materialising
    /// a value per row.
    ///
    /// Returns `None` when any aggregate of the statement cannot be answered
    /// this way, so the caller decodes the segment and takes the general path.
    /// The whole segment is folded only when every aggregate applies: a partial
    /// fold would double-count the ones that did.
    fn vector_partials(
        &self,
        layout: &columnar::Layout<'_>,
        bytes: &[u8],
    ) -> SpydResult<Option<Vec<crate::columnar_aggregate::VectorPartial>>> {
        use crate::columnar_aggregate::{Kernel, VectorPartial};
        // Which fields the aggregates read, so one pass over the segment
        // reads only those columns.
        let mut wanted: Vec<u16> = Vec::with_capacity(self.aggregates.len());
        let mut kernels: Vec<(Kernel, Option<usize>)> = Vec::with_capacity(self.aggregates.len());
        for (position, aggregate) in self.aggregates.iter().enumerate() {
            let Some(column_position) = self.aggregate_positions[position] else {
                // `count()` of the rows, not of a column.
                kernels.push((Kernel::Count, None));
                continue;
            };
            let Some((id, data_type)) = layout.fields.get(column_position) else {
                return Ok(None);
            };
            let Some(kernel) = kernel_for(aggregate, data_type) else {
                return Ok(None);
            };
            wanted.push(*id);
            kernels.push((kernel, Some(column_position)));
        }
        let columns = columnar::vector_columns(layout, bytes, &wanted)?;
        // `vector_columns` verified this same body.
        let rows = columnar::vector_row_count_verified(bytes, true)? as u64;
        let mut partials: Vec<VectorPartial> = Vec::with_capacity(self.aggregates.len());
        for (kernel, column_position) in kernels {
            let Some(column_position) = column_position else {
                partials.push(VectorPartial::Count(rows));
                continue;
            };
            let Some((id, data_type)) = layout.fields.get(column_position) else {
                return Ok(None);
            };
            let Some(column) = columns.get(id) else {
                return Ok(None);
            };
            match crate::columnar_aggregate::accumulate(column, data_type, kernel)? {
                Some(partial) => partials.push(partial),
                None => return Ok(None),
            }
        }
        Ok(Some(partials))
    }

    fn kernel_partial(
        &self,
        decoded: &columnar::DecodedSegment,
        mask: &[u8],
        position: usize,
        aggregate: &Aggregate,
        count_before: u64,
    ) -> Option<Accumulator> {
        let Some(column_position) = self.aggregate_positions[position] else {
            // `count()` counts the rows themselves, not a column value.
            return Some(Accumulator::Count(simd::count_present(mask)));
        };
        let column = decoded.columns.get(column_position)?;
        if column.len() != mask.len() {
            return None;
        }
        if aggregate.kind == AggregateKind::Exact(AggregateFunction::Count) {
            return Some(count_partial(column, mask));
        }
        // An approximate aggregate keeps a sketch of the values themselves, so
        // it reads the segment through the row accumulator; the sketch is the
        // same whichever path feeds it.
        let exact = aggregate.kind.exact()?;
        let (values, present) = kernel_column(column, mask)?;
        match exact {
            // A fit reads a vector a row, which the kernel path does not model.
            AggregateFunction::Sum | AggregateFunction::Avg => {
                sum_partial(aggregate, &values, &present, count_before)
            }
            AggregateFunction::Min => Some(extreme_partial(aggregate, &values, &present, true)),
            AggregateFunction::Max => Some(extreme_partial(aggregate, &values, &present, false)),
            AggregateFunction::Count => unreachable!("count returned above"),
        }
    }
}

/// A column that a kernel can read: one typed buffer and one presence byte
/// per row.
enum KernelValues {
    /// Every row is null or outside the aggregate.
    Null,
    Signed(Vec<i64>),
    Unsigned(Vec<u64>),
    Float(Vec<f64>),
}

enum KernelKind {
    Signed,
    Unsigned,
    Float,
    Unsupported,
}

/// Prepare one decoded column for the kernels.
///
/// A masked or null row keeps its slot and loses its presence bit, so a kernel
/// can read the buffer positionally. `None` means the column is not a plain
/// integer or a finite `f64` column, and the aggregate keeps the row
/// accumulator for this segment.
fn kernel_column(column: &[Value], mask: &[u8]) -> Option<(KernelValues, Vec<u8>)> {
    let kind = column.iter().find_map(|value| match value {
        Value::Null => None,
        Value::I64(_) => Some(KernelKind::Signed),
        Value::U64(_) => Some(KernelKind::Unsigned),
        Value::F64(_) => Some(KernelKind::Float),
        _ => Some(KernelKind::Unsupported),
    });
    let Some(kind) = kind else {
        return Some((KernelValues::Null, vec![0u8; column.len()]));
    };
    match kind {
        KernelKind::Unsupported => None,
        KernelKind::Signed => {
            let (values, present) = collect_column(column, mask, 0, |value| match value {
                Value::I64(value) => Some(*value),
                _ => None,
            })?;
            Some((KernelValues::Signed(values), present))
        }
        KernelKind::Unsigned => {
            let (values, present) = collect_column(column, mask, 0, |value| match value {
                Value::U64(value) => Some(*value),
                _ => None,
            })?;
            Some((KernelValues::Unsigned(values), present))
        }
        KernelKind::Float => {
            // Only a finite column has an exact min, max, and (below) sum:
            // the row accumulator gives NaN and infinities their own answer.
            let (values, present) = collect_column(column, mask, 0.0, |value| match value {
                Value::F64(value) if value.is_finite() => Some(*value),
                _ => None,
            })?;
            Some((KernelValues::Float(values), present))
        }
    }
}

fn collect_column<T: Copy>(
    column: &[Value],
    mask: &[u8],
    absent: T,
    value_of: impl Fn(&Value) -> Option<T>,
) -> Option<(Vec<T>, Vec<u8>)> {
    let mut values = Vec::with_capacity(column.len());
    let mut present = Vec::with_capacity(column.len());
    for (value, live) in column.iter().zip(mask) {
        if *live == 0 || matches!(value, Value::Null) {
            values.push(absent);
            present.push(0);
            continue;
        }
        values.push(value_of(value)?);
        present.push(1);
    }
    Some((values, present))
}

/// The `Value` at one row of a vector column.
///
/// A dictionary column reads its entry table, a run-length column walks its
/// runs, and a plain column decodes just that one value, so no column is
/// materialised in full.
fn vector_value_at(
    column: &columnar::VectorColumn,
    ordinal: usize,
    data_type: &DataType,
) -> Option<Value> {
    match column {
        columnar::VectorColumn::Dictionary { values, ids, nulls } => {
            if crate::columnar_aggregate::is_null(nulls, ordinal) {
                return Some(Value::Null);
            }
            let id = ids.get(ordinal)?;
            if *id == u32::MAX {
                return Some(Value::Null);
            }
            values.get(*id as usize).cloned()
        }
        columnar::VectorColumn::RunLength { runs, nulls } => {
            if crate::columnar_aggregate::is_null(nulls, ordinal) {
                return Some(Value::Null);
            }
            let mut index = 0usize;
            for (count, value) in runs {
                let next = index + *count as usize;
                if ordinal < next {
                    return Some(value.clone());
                }
                index = next;
            }
            None
        }
        columnar::VectorColumn::Plain { values, nulls } => {
            if crate::columnar_aggregate::is_null(nulls, ordinal) {
                return Some(Value::Null);
            }
            let bytes = values.get(ordinal)?;
            decode_plain_value(bytes, data_type).ok()
        }
    }
}

/// A group-key column as its values, one per row, without a decode per row.
///
/// A dictionary column resolves each row through an identifier table, so the
/// conversion happens once per distinct value rather than once per row.
fn key_values_of(
    column: &columnar::VectorColumn,
    data_type: &DataType,
    rows: usize,
) -> SpydResult<Option<Vec<Value>>> {
    Ok(match column {
        columnar::VectorColumn::Dictionary { values, ids, nulls } => {
            let mut out = Vec::with_capacity(rows);
            for index in 0..rows {
                if crate::columnar_aggregate::is_null(nulls, index) {
                    out.push(Value::Null);
                    continue;
                }
                let Some(value) = ids.get(index).and_then(|id| values.get(*id as usize)) else {
                    return Ok(None);
                };
                out.push(value.clone());
            }
            Some(out)
        }
        columnar::VectorColumn::RunLength { runs, nulls } => {
            let mut out = Vec::with_capacity(rows);
            let mut index = 0usize;
            for (count, value) in runs {
                for _ in 0..*count {
                    if index >= rows {
                        break;
                    }
                    out.push(if crate::columnar_aggregate::is_null(nulls, index) {
                        Value::Null
                    } else {
                        value.clone()
                    });
                    index += 1;
                }
            }
            if out.len() == rows { Some(out) } else { None }
        }
        columnar::VectorColumn::Plain { values, nulls } => {
            let mut out = Vec::with_capacity(rows);
            for (index, bytes) in values.iter().enumerate() {
                if crate::columnar_aggregate::is_null(nulls, index) {
                    out.push(Value::Null);
                    continue;
                }
                out.push(decode_plain_value(bytes, data_type)?);
            }
            Some(out)
        }
    })
}

/// Decode one field encoding into a `Value` of its own type.
/// The `Value` of `data_type` that the `i64` stands for.
fn i64_to_value(value: i64, data_type: &DataType) -> Value {
    match data_type {
        DataType::I8 => Value::I8(value as i8),
        DataType::I16 => Value::I16(value as i16),
        DataType::I32 => Value::I32(value as i32),
        DataType::I64 => Value::I64(value),
        DataType::U8 => Value::U8(value as u8),
        DataType::U16 => Value::U16(value as u16),
        DataType::U32 => Value::U32(value as u32),
        DataType::U64 => Value::U64(value as u64),
        DataType::F32 => Value::F32(value as f32),
        DataType::F64 => Value::F64(value as f64),
        _ => Value::I64(value),
    }
}

/// The `Value` of `data_type` that `value` stands for.
fn decode_plain_value(bytes: &[u8], data_type: &DataType) -> SpydResult<Value> {
    // A columnar body stores a field with `row::encode_field`, which writes a
    // value in the type's own little-endian form. It is *not* the sortable key
    // encoding: reading it with `decode_value` would interpret the bytes as a
    // big-endian sorted key and fail.
    let mut input = bytes;
    crate::row::decode_field(&mut input, data_type)
}

/// An aggregate argument as its `i64` values, one per row, or `None` for a
/// null.
fn integer_values_of(
    column: &columnar::VectorColumn,
    data_type: &DataType,
    rows: usize,
) -> SpydResult<Option<Vec<Option<i64>>>> {
    if !matches!(
        data_type,
        DataType::I8
            | DataType::I16
            | DataType::I32
            | DataType::I64
            | DataType::U8
            | DataType::U16
            | DataType::U32
            | DataType::U64
    ) {
        return Ok(None);
    }
    let values = match key_values_of(column, data_type, rows)? {
        Some(values) => values,
        None => return Ok(None),
    };
    let mut out = Vec::with_capacity(rows);
    for value in values {
        match value {
            Value::Null => out.push(None),
            other => match integer_of_value(&other) {
                Some(value) => out.push(Some(value)),
                None => return Ok(None),
            },
        }
    }
    Ok(Some(out))
}

/// The `i64` a value holds, or `None` when it does not fit.
fn integer_of_value(value: &Value) -> Option<i64> {
    match value {
        Value::I8(value) => Some(i64::from(*value)),
        Value::I16(value) => Some(i64::from(*value)),
        Value::I32(value) => Some(i64::from(*value)),
        Value::I64(value) => Some(*value),
        Value::U8(value) => Some(i64::from(*value)),
        Value::U16(value) => Some(i64::from(*value)),
        Value::U32(value) => Some(i64::from(*value)),
        Value::U64(value) => i64::try_from(*value).ok(),
        _ => None,
    }
}

/// Fold one value into a group's accumulator, `repeat` times.
///
/// The accumulators here are the same ones the row path uses, so this adds the
/// value exactly as `Accumulator::add` would: an exact sum keeps `i128`, a
/// float sum keeps `f64`, a count adds one, and an extreme compares.
fn fold_vector(
    accumulator: &mut Accumulator,
    kernel: crate::columnar_aggregate::Kernel,
    value: i64,
    repeat: u64,
    aggregate: &Aggregate,
) {
    use crate::columnar_aggregate::Kernel;
    match (kernel, accumulator) {
        (Kernel::Count, Accumulator::Count(count)) => {
            *count = count.saturating_add(repeat);
        }
        (Kernel::Sum, Accumulator::Exact { sum, count, .. }) => {
            *sum = sum.saturating_add(i128::from(value) * i128::from(repeat));
            *count = count.saturating_add(repeat);
        }
        (Kernel::Sum, Accumulator::Float { sum, count }) => {
            *sum += value as f64 * repeat as f64;
            *count = count.saturating_add(repeat);
        }
        (Kernel::Extremes, Accumulator::Extreme(current)) => {
            // Keep the value in the aggregate's own result type, so the
            // comparison and the output both see the same type the row path
            // would have produced.
            let candidate = match &aggregate.output {
                DataType::F32 => Value::F32(value as f32),
                DataType::F64 => Value::F64(value as f64),
                _ => Value::I64(value),
            };
            let minimum = matches!(aggregate.kind.exact(), Some(AggregateFunction::Min));
            let take = match current {
                None => true,
                Some(existing) => {
                    let order = crate::types::compare(&candidate, existing);
                    if minimum {
                        order == Some(std::cmp::Ordering::Less)
                    } else {
                        order == Some(std::cmp::Ordering::Greater)
                    }
                }
            };
            if take {
                *current = Some(candidate);
            }
        }
        // Any other pairing means the vector path was asked for a shape it
        // does not fold, which the callers already refuse.
        _ => {}
    }
}

/// The kernel that vectorises `aggregate` over a column of `data_type`, or
/// `None` when the aggregate has no vector form.
///
/// `count`, `sum`, `min`, and `max` of a whole number are folded straight out
/// of the encoded column. Every other aggregate keeps a sketch or a decimal
/// accumulator of its own, which the row path already feeds correctly.
fn kernel_for(
    aggregate: &Aggregate,
    data_type: &DataType,
) -> Option<crate::columnar_aggregate::Kernel> {
    use crate::columnar_aggregate::Kernel;
    if !matches!(
        data_type,
        DataType::I8
            | DataType::I16
            | DataType::I32
            | DataType::I64
            | DataType::U8
            | DataType::U16
            | DataType::U32
            | DataType::U64
    ) {
        return None;
    }
    let exact = aggregate.kind.exact()?;
    match exact {
        AggregateFunction::Count => Some(Kernel::Count),
        AggregateFunction::Sum => Some(Kernel::Sum),
        AggregateFunction::Min | AggregateFunction::Max => Some(Kernel::Extremes),
        // `avg` of an integer column accumulates in floating point in the row
        // path, and a vector fold would have to reproduce that rounding
        // exactly. The general path keeps it.
        AggregateFunction::Avg => None,
        // A fit keeps its rows, which a vector partial cannot carry.
    }
}

/// The accumulator that a vector partial stands for.
///
/// The partial carries the same numbers the row kernels produce, so the
/// conversion is a change of representation: a count, an exact sum, or an
/// extreme.
fn accumulator_for(
    partial: crate::columnar_aggregate::VectorPartial,
    aggregate: &Aggregate,
) -> Option<Accumulator> {
    use crate::columnar_aggregate::VectorPartial;
    match partial {
        VectorPartial::Count(count) => Some(match aggregate.kind.exact() {
            Some(AggregateFunction::Count) => Accumulator::Count(count),
            _ => return None,
        }),
        VectorPartial::CountSum { count, sum } => match aggregate.kind.exact() {
            Some(AggregateFunction::Sum) => Some(Accumulator::Exact {
                sum,
                scale: 0,
                count,
            }),
            Some(AggregateFunction::Count) => Some(Accumulator::Count(count)),
            _ => None,
        },
        VectorPartial::CountExtremes { count, min, max } => {
            let minimum = matches!(aggregate.kind.exact(), Some(AggregateFunction::Min));
            let extreme = if minimum { min } else { max };
            let _ = count;
            Some(match extreme {
                Some(value) => Accumulator::Extreme(Some(Value::I64(value))),
                None => Accumulator::new(aggregate),
            })
        }
    }
}

/// How many rows of a `count(value)` are both visible and non-null.
fn count_partial(column: &[Value], mask: &[u8]) -> Accumulator {
    let mut present = Vec::with_capacity(column.len());
    for (value, live) in column.iter().zip(mask) {
        present.push(u8::from(*live != 0 && !matches!(value, Value::Null)));
    }
    Accumulator::Count(simd::count_present(&present))
}

/// The largest whole `f64`, and the most values, for which every partial sum
/// of a lane kernel is still an exact integer: `2^26 * 2^26 = 2^52`, below the
/// `2^53` where an `f64` stops holding every integer. Such a sum does not
/// depend on the order of its additions, so the kernel and the row
/// accumulator always agree.
const EXACT_FLOAT_LIMIT: u64 = 1 << 26;
const EXACT_FLOAT_COUNT: u64 = 1 << 26;

/// The partial of `sum` or `avg`, or `None` when the exact accumulator has to
/// see every value instead.
fn sum_partial(
    aggregate: &Aggregate,
    values: &KernelValues,
    present: &[u8],
    count_before: u64,
) -> Option<Accumulator> {
    let average = aggregate.kind == AggregateKind::Exact(AggregateFunction::Avg);
    match values {
        KernelValues::Null => Some(Accumulator::new(aggregate)),
        KernelValues::Signed(values) => match simd::sum_i64(values, present) {
            simd::Sum::Empty => Some(Accumulator::new(aggregate)),
            simd::Sum::Overflow => None,
            simd::Sum::Value { sum, count } => {
                if average {
                    // `avg` of an integer column is a float accumulation in
                    // the row path; keep it only while every conversion and
                    // addition is exact.
                    exact_integer_sum(values, present, count_before)?;
                    float_partial(aggregate, sum as f64, count)
                } else {
                    exact_partial(aggregate, i128::from(sum), count)
                }
            }
        },
        KernelValues::Unsigned(values) => match simd::sum_u64(values, present) {
            simd::Sum::Empty => Some(Accumulator::new(aggregate)),
            simd::Sum::Overflow => None,
            simd::Sum::Value { sum, count } => {
                if average {
                    exact_unsigned_sum(values, present, count_before)?;
                    float_partial(aggregate, sum as f64, count)
                } else {
                    exact_partial(aggregate, i128::from(sum), count)
                }
            }
        },
        KernelValues::Float(values) => {
            exact_float_sum(values, present, count_before)?;
            match simd::sum_f64(values, present) {
                simd::Sum::Empty => Some(Accumulator::new(aggregate)),
                simd::Sum::Overflow => None,
                simd::Sum::Value { sum, count } => float_partial(aggregate, sum, count),
            }
        }
    }
}

/// The partial of `min` or `max`, with the empty accumulator when no row is
/// present.
fn extreme_partial(
    aggregate: &Aggregate,
    values: &KernelValues,
    present: &[u8],
    minimum: bool,
) -> Accumulator {
    let extreme = match values {
        KernelValues::Null => None,
        KernelValues::Signed(values) => {
            let extreme = if minimum {
                simd::min_i64(values, present)
            } else {
                simd::max_i64(values, present)
            };
            extreme.map(Value::I64)
        }
        KernelValues::Unsigned(values) => {
            let extreme = if minimum {
                simd::min_u64(values, present)
            } else {
                simd::max_u64(values, present)
            };
            extreme.map(Value::U64)
        }
        KernelValues::Float(values) => {
            let extreme = if minimum {
                simd::min_f64(values, present)
            } else {
                simd::max_f64(values, present)
            };
            extreme.map(Value::F64)
        }
    };
    match extreme {
        Some(value) => Accumulator::Extreme(Some(value)),
        None => Accumulator::new(aggregate),
    }
}

/// Fill a fresh accumulator of the shape that `sum` over an integer column
/// finished with, or report that the aggregate does not have that shape.
fn exact_partial(aggregate: &Aggregate, sum: i128, count: u64) -> Option<Accumulator> {
    let mut partial = Accumulator::new(aggregate);
    let Accumulator::Exact {
        sum: slot,
        scale,
        count: slot_count,
    } = &mut partial
    else {
        return None;
    };
    if *scale != 0 {
        return None;
    }
    *slot = sum;
    *slot_count = count;
    Some(partial)
}

/// Fill a fresh accumulator of the shape that a float sum finished with.
fn float_partial(aggregate: &Aggregate, sum: f64, count: u64) -> Option<Accumulator> {
    let mut partial = Accumulator::new(aggregate);
    let Accumulator::Float {
        sum: slot,
        count: slot_count,
    } = &mut partial
    else {
        return None;
    };
    *slot = sum;
    *slot_count = count;
    Some(partial)
}

/// How many present rows an `f64` sum may add: every value is a whole number
/// of at most `EXACT_FLOAT_LIMIT`, and the whole group stays below
/// `EXACT_FLOAT_COUNT` values, so no addition rounds.
fn exact_float_sum(values: &[f64], present: &[u8], count_before: u64) -> Option<u64> {
    let mut count = 0u64;
    for (value, live) in values.iter().zip(present) {
        if *live == 0 {
            continue;
        }
        if value.fract() != 0.0 || value.abs() > EXACT_FLOAT_LIMIT as f64 {
            return None;
        }
        count += 1;
    }
    exact_count(count_before, count)
}

fn exact_integer_sum(values: &[i64], present: &[u8], count_before: u64) -> Option<u64> {
    let mut count = 0u64;
    for (value, live) in values.iter().zip(present) {
        if *live == 0 {
            continue;
        }
        if value.unsigned_abs() > EXACT_FLOAT_LIMIT {
            return None;
        }
        count += 1;
    }
    exact_count(count_before, count)
}

fn exact_unsigned_sum(values: &[u64], present: &[u8], count_before: u64) -> Option<u64> {
    let mut count = 0u64;
    for (value, live) in values.iter().zip(present) {
        if *live == 0 {
            continue;
        }
        if *value > EXACT_FLOAT_LIMIT {
            return None;
        }
        count += 1;
    }
    exact_count(count_before, count)
}

fn exact_count(count_before: u64, count: u64) -> Option<u64> {
    let total = count_before.checked_add(count)?;
    (total <= EXACT_FLOAT_COUNT).then_some(total)
}

impl Operator for ColumnarAggregateOperator<'_> {
    fn next(&mut self) -> SpydResult<Option<Row>> {
        if let Some(fallback) = self.fallback.as_mut() {
            return fallback.next();
        }
        self.run()?;
        if let Some(fallback) = self.fallback.as_mut() {
            return fallback.next();
        }
        Ok(self.output.pop_front())
    }
}

impl Drop for ColumnarAggregateOperator<'_> {
    fn drop(&mut self) {
        self.runtime.budget.give_back(self.held);
    }
}

struct MergeJoinRow {
    row: Row,
    key: Option<Vec<u8>>,
}

struct MergeJoinOperator<'a> {
    left: Option<Box<dyn Operator + 'a>>,
    right: Option<Box<dyn Operator + 'a>>,
    left_width: usize,
    right_width: usize,
    kind: JoinKind,
    condition: Option<&'a Expr>,
    equal: &'a [(Expr, Expr, Collation)],
    runtime: &'a Runtime<'a>,
    output: VecDeque<Row>,
    held: usize,
}

impl MergeJoinOperator<'_> {
    fn key(&self, row: &[Value], left: bool) -> SpydResult<Option<Vec<u8>>> {
        let mut key = Vec::new();
        for (on_left, on_right, collation) in self.equal {
            let value = if left { on_left } else { on_right }.eval(row, &self.runtime.context)?;
            if value.is_null() {
                return Ok(None);
            }
            group_key_with(&mut key, &value, *collation);
        }
        Ok(Some(key))
    }

    fn read(&mut self, left: bool) -> SpydResult<Vec<MergeJoinRow>> {
        let input = if left {
            self.left.take()
        } else {
            self.right.take()
        };
        let Some(mut input) = input else {
            return Ok(Vec::new());
        };
        let mut rows = Vec::new();
        while let Some(row) = input.next()? {
            let size = row_size(&row);
            self.runtime.budget.take(size)?;
            self.held += size;
            let key = self.key(&row, left)?;
            if let Some(key) = &key {
                let size = key.len() + 48;
                self.runtime.budget.take(size)?;
                self.held += size;
            }
            rows.push(MergeJoinRow { row, key });
        }
        rows.sort_by(|left, right| match (&left.key, &right.key) {
            (Some(left), Some(right)) => left.cmp(right),
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => std::cmp::Ordering::Equal,
        });
        Ok(rows)
    }

    fn push(&mut self, row: Row) -> SpydResult<()> {
        let size = row_size(&row);
        self.runtime.budget.take(size)?;
        self.held += size;
        self.output.push_back(row);
        Ok(())
    }

    fn left_row(&self, row: &[Value]) -> Row {
        let mut result = row.to_vec();
        result.resize(self.left_width + self.right_width, Value::Null);
        result
    }

    fn right_row(&self, row: &[Value]) -> Row {
        let mut result = vec![Value::Null; self.left_width];
        result.extend_from_slice(row);
        result
    }

    fn joined(&self, left: &[Value], right: &[Value]) -> Row {
        let mut result = Vec::with_capacity(self.left_width + self.right_width);
        result.extend_from_slice(left);
        result.extend_from_slice(right);
        result
    }

    fn run(&mut self) -> SpydResult<()> {
        let left = self.read(true)?;
        let right = self.read(false)?;
        let mut left_position = 0;
        let mut right_position = 0;
        let mut right_matched = vec![false; right.len()];
        while left_position < left.len() || right_position < right.len() {
            if left_position == left.len() {
                while right_position < right.len() {
                    if matches!(self.kind, JoinKind::Right | JoinKind::Full)
                        && !right_matched[right_position]
                    {
                        self.push(self.right_row(&right[right_position].row))?;
                    }
                    right_position += 1;
                }
                break;
            }
            if right_position == right.len() {
                if matches!(self.kind, JoinKind::Left | JoinKind::Full | JoinKind::Anti) {
                    self.push(self.left_row(&left[left_position].row))?;
                }
                left_position += 1;
                continue;
            }
            let left_key = &left[left_position].key;
            let right_key = &right[right_position].key;
            if left_key.is_none() {
                if matches!(self.kind, JoinKind::Left | JoinKind::Full | JoinKind::Anti) {
                    self.push(self.left_row(&left[left_position].row))?;
                }
                left_position += 1;
                continue;
            }
            if right_key.is_none() {
                right_position += 1;
                continue;
            }
            match left_key.cmp(right_key) {
                std::cmp::Ordering::Less => {
                    if matches!(self.kind, JoinKind::Left | JoinKind::Full | JoinKind::Anti) {
                        self.push(self.left_row(&left[left_position].row))?;
                    }
                    left_position += 1;
                }
                std::cmp::Ordering::Greater => {
                    if matches!(self.kind, JoinKind::Right | JoinKind::Full) {
                        self.push(self.right_row(&right[right_position].row))?;
                    }
                    right_position += 1;
                }
                std::cmp::Ordering::Equal => {
                    let left_end = left_position
                        + left[left_position..]
                            .iter()
                            .take_while(|row| row.key == *left_key)
                            .count();
                    let right_end = right_position
                        + right[right_position..]
                            .iter()
                            .take_while(|row| row.key == *right_key)
                            .count();
                    for left_row in &left[left_position..left_end] {
                        let mut matched = false;
                        for right_index in right_position..right_end {
                            let combined = self.joined(&left_row.row, &right[right_index].row);
                            if let Some(condition) = self.condition
                                && !condition.holds(&combined, &self.runtime.context)?
                            {
                                continue;
                            }
                            matched = true;
                            right_matched[right_index] = true;
                            if matches!(
                                self.kind,
                                JoinKind::Inner | JoinKind::Left | JoinKind::Right | JoinKind::Full
                            ) {
                                self.push(combined)?;
                            }
                        }
                        match self.kind {
                            JoinKind::Semi if matched => self.push(left_row.row.clone())?,
                            JoinKind::Anti if !matched => self.push(left_row.row.clone())?,
                            JoinKind::Left | JoinKind::Full if !matched => {
                                self.push(self.left_row(&left_row.row))?;
                            }
                            _ => {}
                        }
                    }
                    left_position = left_end;
                    right_position = right_end;
                }
            }
        }
        Ok(())
    }
}

impl Operator for MergeJoinOperator<'_> {
    fn next(&mut self) -> SpydResult<Option<Row>> {
        self.run()?;
        let Some(row) = self.output.pop_front() else {
            return Ok(None);
        };
        let size = row_size(&row);
        self.runtime.budget.give_back(size);
        self.held = self.held.saturating_sub(size);
        Ok(Some(row))
    }
}

impl Drop for MergeJoinOperator<'_> {
    fn drop(&mut self) {
        self.runtime.budget.give_back(self.held);
    }
}

// ------------------------------------------------------------------ joins

struct JoinOperator<'a> {
    left: Option<Box<dyn Operator + 'a>>,
    /// The right input, until it is read into the table.
    right: Option<Box<dyn Operator + 'a>>,
    left_width: usize,
    right_width: usize,
    kind: JoinKind,
    condition: Option<&'a Expr>,
    equal: &'a [(Expr, Expr, crate::collation::Collation)],
    runtime: &'a Runtime<'a>,
    /// Every row of the right input.
    built: Vec<Row>,
    /// The rows of the right input by the key of their equal values.
    table: HashMap<Vec<u8>, Vec<usize>>,
    /// Which rows of the right input found a match, for right and full joins.
    matched: Vec<bool>,
    pending: VecDeque<Row>,
    /// The position of the next right row to report unmatched, once the left
    /// input is done.
    unmatched: Option<usize>,
    held: usize,
    /// A partitioned join that takes over when the in-memory build does not
    /// fit the query budget.
    grace: Option<GraceJoin<'a>>,
    /// A partition of a grace join must not start another grace join when it
    /// is too large; the build then reports the memory error normally.
    spill_allowed: bool,
}

struct GraceJoin<'a> {
    _area: SpillArea,
    left: Vec<PathBuf>,
    right: Vec<PathBuf>,
    next: usize,
    active: Option<Box<JoinOperator<'a>>>,
    left_width: usize,
    right_width: usize,
    kind: JoinKind,
    condition: Option<&'a Expr>,
    equal: &'a [(Expr, Expr, crate::collation::Collation)],
    runtime: &'a Runtime<'a>,
}

impl JoinOperator<'_> {
    /// Read the right input into memory and index it by its equal values.
    fn build(&mut self) -> SpydResult<()> {
        let Some(mut right) = self.right.take() else {
            return Ok(());
        };
        while let Some(row) = right.next()? {
            let size = row_size(&row);
            if self.spill_allowed && !self.equal.is_empty() && self.budget_would_exceed(size) {
                return self.start_grace(Some(row), right);
            }
            match self.runtime.budget.take(size) {
                Ok(()) => {}
                Err(error)
                    if self.spill_allowed
                        && !self.equal.is_empty()
                        && matches!(
                            &error,
                            SpydError::Query(QueryError::ResourceBudgetExceeded(_))
                        ) =>
                {
                    return self.start_grace(Some(row), right);
                }
                Err(error) => return Err(error),
            }
            self.held += size;
            if !self.equal.is_empty()
                && let Some(key) = self.key(&row, false)?
            {
                // The hash table is memory that the query holds, exactly like
                // the rows that it indexes. Charging only the rows would let a
                // join with many equal keys exceed the budget without being
                // stopped.
                let size = key.len() + 48;
                if self.spill_allowed && self.budget_would_exceed(size) {
                    return self.start_grace(Some(row), right);
                }
                match self.runtime.budget.take(size) {
                    Ok(()) => {}
                    Err(error)
                        if self.spill_allowed
                            && matches!(
                                &error,
                                SpydError::Query(QueryError::ResourceBudgetExceeded(_))
                            ) =>
                    {
                        return self.start_grace(Some(row), right);
                    }
                    Err(error) => return Err(error),
                }
                self.held += size;
                self.table.entry(key).or_default().push(self.built.len());
            }
            self.built.push(row);
        }
        self.matched = vec![false; self.built.len()];
        Ok(())
    }

    fn budget_would_exceed(&self, size: usize) -> bool {
        self.runtime.budget.used().saturating_add(size) > self.runtime.budget.limit()
    }

    /// Move the part of the right side already read, and both remaining
    /// inputs, into hash partitions. A partition that fits is then joined with
    /// the ordinary in-memory path.
    fn start_grace(
        &mut self,
        current: Option<Row>,
        mut right: Box<dyn Operator + '_>,
    ) -> SpydResult<()> {
        let Some(mut left) = self.left.take() else {
            return Err(SpydError::Internal(
                "a join lost its left input while starting a grace join".to_owned(),
            ));
        };
        let mut area = SpillArea::new()?;
        let mut left_paths = Vec::with_capacity(GRACE_JOIN_PARTITIONS);
        let mut left_writers = Vec::with_capacity(GRACE_JOIN_PARTITIONS);
        let mut right_paths = Vec::with_capacity(GRACE_JOIN_PARTITIONS);
        let mut right_writers = Vec::with_capacity(GRACE_JOIN_PARTITIONS);
        for _ in 0..GRACE_JOIN_PARTITIONS {
            let (path, writer) = area.writer()?;
            left_paths.push(path);
            left_writers.push(writer);
            let (path, writer) = area.writer()?;
            right_paths.push(path);
            right_writers.push(writer);
        }

        let built = std::mem::take(&mut self.built);
        for row in built {
            let partition = self.partition(&row, false)?;
            write_spill_row(&mut right_writers[partition], &row)?;
        }
        if let Some(row) = current {
            let partition = self.partition(&row, false)?;
            write_spill_row(&mut right_writers[partition], &row)?;
        }
        self.runtime.budget.give_back(self.held);
        self.held = 0;
        while let Some(row) = right.next()? {
            let partition = self.partition(&row, false)?;
            write_spill_row(&mut right_writers[partition], &row)?;
        }
        while let Some(row) = left.next()? {
            let partition = self.partition(&row, true)?;
            write_spill_row(&mut left_writers[partition], &row)?;
        }
        for writer in &mut left_writers {
            writer.flush().map_err(SpydError::Io)?;
        }
        for writer in &mut right_writers {
            writer.flush().map_err(SpydError::Io)?;
        }
        drop(left_writers);
        drop(right_writers);

        self.table.clear();
        self.matched.clear();
        self.pending.clear();
        self.unmatched = None;
        self.right = None;
        self.grace = Some(GraceJoin {
            _area: area,
            left: left_paths,
            right: right_paths,
            next: 0,
            active: None,
            left_width: self.left_width,
            right_width: self.right_width,
            kind: self.kind,
            condition: self.condition,
            equal: self.equal,
            runtime: self.runtime,
        });
        Ok(())
    }

    fn partition(&self, row: &Row, left: bool) -> SpydResult<usize> {
        let key = self.key(row, left)?;
        Ok(key.as_deref().map_or(0, |key| {
            crc32c::crc32c(key) as usize % GRACE_JOIN_PARTITIONS
        }))
    }

    /// The key of the equal values of a row, or `None` when one of them is
    /// null, which equals nothing.
    fn key(&self, row: &[Value], left: bool) -> SpydResult<Option<Vec<u8>>> {
        let mut key = Vec::new();
        for (on_left, on_right, collation) in self.equal {
            let value = if left { on_left } else { on_right }.eval(row, &self.runtime.context)?;
            if let Value::Null = value {
                return Ok(None);
            }
            // Numbers of different types that are equal share a key, and two
            // texts that the collation counts equal share one as well, so the
            // hash table matches exactly the rows that the condition does.
            group_key_with(&mut key, &value, *collation);
        }
        Ok(Some(key))
    }

    /// Hold a row that the join produces until the caller pulls it.
    ///
    /// A single left row can match many right rows, and every match is kept
    /// before the first one is returned. The pending rows are charged to the
    /// query budget for that reason, and they are given back as they leave.
    fn push_pending(&mut self, row: Row) -> SpydResult<()> {
        let size = row_size(&row);
        self.runtime.budget.take(size)?;
        self.held += size;
        self.pending.push_back(row);
        Ok(())
    }

    /// Match a batch of left rows against the right rows.
    ///
    /// The right table is immutable while it is probed, so a batch can be
    /// resolved on several threads. Each worker answers with the rows it found
    /// and the right rows they matched, and this thread applies both: the rows
    /// go to the output in left-row order, and a right row that matched is
    /// marked once, here, where nothing else is writing it.
    fn probe_batch(&mut self, left: Vec<Row>) -> SpydResult<()> {
        let workers = self.runtime.parallelism.min(left.len()).max(1);
        if workers <= 1 || left.len() < JOIN_PROBE_BATCH {
            for row in left {
                self.probe(row)?;
            }
            return Ok(());
        }
        let mut results: Vec<Option<SpydResult<ProbeResult>>>;
        let mut inline: Vec<(usize, &[Row])> = Vec::new();
        {
            let table = &self.table;
            let built = &self.built;
            let kind = self.kind;
            let condition = self.condition;
            let equal = self.equal;
            let context = WorkerContext::of(&self.runtime.context);
            let (left_width, right_width) = (self.left_width, self.right_width);
            let budget = self.runtime.budget;
            let chunk = left.len().div_ceil(workers);
            let mut slots: Vec<Option<SpydResult<ProbeResult>>> =
                (0..left.len().div_ceil(chunk)).map(|_| None).collect();
            {
                std::thread::scope(|scope| {
                    let mut handles = Vec::new();
                    for (index, batch) in left.chunks(chunk).enumerate() {
                        let spawned = std::thread::Builder::new()
                            .name(format!("spyd-join-{index}"))
                            .stack_size(2 * 1024 * 1024)
                            .spawn_scoped(scope, move || {
                                let context = context.context();
                                probe_batch(
                                    batch,
                                    table,
                                    built,
                                    kind,
                                    condition,
                                    equal,
                                    &context,
                                    left_width,
                                    right_width,
                                    budget,
                                )
                            });
                        match spawned {
                            Ok(handle) => handles.push((index, handle)),
                            // A host that refuses a thread must slow the batch
                            // down, not fail it.
                            Err(_) => inline.push((index, batch)),
                        }
                    }
                    for (index, handle) in handles {
                        slots[index] = Some(match handle.join() {
                            Ok(result) => result,
                            Err(_) => Err(SpydError::Internal(
                                "a worker of a join probe panicked".to_owned(),
                            )),
                        });
                    }
                });
            }
            results = slots;
        }
        for (index, batch) in inline {
            let context = WorkerContext::of(&self.runtime.context).context();
            let result = probe_batch(
                batch,
                &self.table,
                &self.built,
                self.kind,
                self.condition,
                self.equal,
                &context,
                self.left_width,
                self.right_width,
                self.runtime.budget,
            );
            results[index] = Some(result);
        }
        // The chunks are applied in left-row order, so the answer is the order
        // a sequential probe would produce.
        for result in results.into_iter() {
            let result = result.ok_or_else(|| {
                SpydError::Internal("a worker of a join probe stopped".to_owned())
            })??;
            for position in result.matched {
                self.matched[position] = true;
            }
            for row in result.rows {
                self.push_pending(row)?;
            }
        }
        Ok(())
    }

    /// Match one left row against the right rows.
    fn probe(&mut self, left: Row) -> SpydResult<()> {
        // A cross join probes every right row for every left one, so one call
        // here can be the whole statement's work; the deadline is checked before
        // it rather than only after.
        self.runtime.budget.check_deadline()?;
        let candidates: Vec<usize> = if self.equal.is_empty() {
            (0..self.built.len()).collect()
        } else {
            match self.key(&left, true)? {
                Some(key) => self.table.get(&key).cloned().unwrap_or_default(),
                None => Vec::new(),
            }
        };
        let mut found = false;
        for (candidate_index, position) in candidates.into_iter().enumerate() {
            if candidate_index.is_multiple_of(256) {
                self.runtime.budget.check_deadline()?;
            }
            let mut combined = Vec::with_capacity(self.left_width + self.right_width);
            combined.extend(left.iter().cloned());
            combined.extend(self.built[position].iter().cloned());
            if let Some(condition) = self.condition
                && !condition.holds(&combined, &self.runtime.context)?
            {
                continue;
            }
            found = true;
            self.matched[position] = true;
            match self.kind {
                JoinKind::Semi | JoinKind::Anti => break,
                _ => self.push_pending(combined)?,
            }
        }
        match self.kind {
            JoinKind::Semi if found => self.push_pending(left)?,
            JoinKind::Anti if !found => self.push_pending(left)?,
            JoinKind::Left | JoinKind::Full if !found => {
                let mut extended = left;
                extended.resize(self.left_width + self.right_width, Value::Null);
                self.push_pending(extended)?;
            }
            _ => {}
        }
        Ok(())
    }
}

impl Operator for JoinOperator<'_> {
    fn next(&mut self) -> SpydResult<Option<Row>> {
        // A join is the one operator that can run for a very long time without
        // producing a row the caller sees — a cross join of two large inputs
        // builds and probes every pair — so the deadline is checked here rather
        // than only between rows at the top. Without it a statement that its
        // caller abandoned at 300 ms kept a worker for the whole cross product.
        self.runtime.budget.check_deadline()?;
        if let Some(grace) = self.grace.as_mut() {
            return grace.next();
        }
        self.build()?;
        if let Some(grace) = self.grace.as_mut() {
            return grace.next();
        }
        loop {
            if let Some(row) = self.pending.pop_front() {
                // The row leaves the operator for the caller, so the budget
                // that the operator held for it is released. The caller's
                // collector charges it again if it keeps the row.
                let size = row_size(&row);
                self.runtime.budget.give_back(size);
                self.held = self.held.saturating_sub(size);
                return Ok(Some(row));
            }
            if self.unmatched.is_none() {
                let Some(left) = self.left.as_mut() else {
                    return Ok(None);
                };
                // A batch of left rows is probed together, so the probe can be
                // split across threads; one row at a time cannot. Asking the
                // input for a batch is what lets a parallel scan under it fill
                // that batch on several threads instead of handing over one
                // row at a time.
                let batch = left.next_batch(JOIN_PROBE_BATCH)?.unwrap_or_default();
                if batch.is_empty() {
                    self.unmatched = Some(0);
                } else {
                    self.probe_batch(batch)?;
                    continue;
                }
            }
            // The right rows that nothing matched, for right and full joins.
            if !matches!(self.kind, JoinKind::Right | JoinKind::Full) {
                return Ok(None);
            }
            let position = self.unmatched.as_mut().expect("set above");
            while *position < self.built.len() && self.matched[*position] {
                *position += 1;
            }
            if *position == self.built.len() {
                return Ok(None);
            }
            let mut row = vec![Value::Null; self.left_width];
            row.extend(self.built[*position].iter().cloned());
            *position += 1;
            return Ok(Some(row));
        }
    }
}

impl GraceJoin<'_> {
    fn next(&mut self) -> SpydResult<Option<Row>> {
        loop {
            if let Some(active) = self.active.as_mut() {
                if let Some(row) = active.next()? {
                    return Ok(Some(row));
                }
                self.active = None;
            }
            if self.next >= self.left.len() {
                return Ok(None);
            }
            let index = self.next;
            self.next += 1;
            let left = SpillRowOperator::open(&self.left[index])?;
            let right = SpillRowOperator::open(&self.right[index])?;
            self.active = Some(Box::new(JoinOperator {
                left: Some(Box::new(left)),
                right: Some(Box::new(right)),
                left_width: self.left_width,
                right_width: self.right_width,
                kind: self.kind,
                condition: self.condition,
                equal: self.equal,
                runtime: self.runtime,
                built: Vec::new(),
                table: HashMap::new(),
                matched: Vec::new(),
                pending: VecDeque::new(),
                unmatched: None,
                held: 0,
                grace: None,
                spill_allowed: false,
            }));
        }
    }
}

impl Drop for GraceJoin<'_> {
    fn drop(&mut self) {
        self.active = None;
    }
}

impl Drop for JoinOperator<'_> {
    fn drop(&mut self) {
        self.runtime.budget.give_back(self.held);
    }
}

struct SetOperationOperator<'a> {
    left: Box<dyn Operator + 'a>,
    right: Option<Box<dyn Operator + 'a>>,
    operator: SetOperator,
    /// The collation of every column of the rows, which is how two rows that
    /// a set operation compares agree.
    collations: Vec<Collation>,
    runtime: &'a Runtime<'a>,
    /// The rows reported so far, for the operations that report each once.
    seen: HashSet<Vec<u8>>,
    /// The multiplicity of each row of the right input, for intersect and
    /// except. The distinct forms only care whether the count is non-zero.
    other: HashMap<Vec<u8>, usize>,
    on_right: bool,
    held: usize,
}

fn row_key(row: &[Value], collations: &[Collation]) -> Vec<u8> {
    let mut key = Vec::new();
    for (position, value) in row.iter().enumerate() {
        let collation = collations
            .get(position)
            .copied()
            .unwrap_or(Collation::Binary);
        group_key_with(&mut key, value, collation);
    }
    key
}

impl SetOperationOperator<'_> {
    fn remember(&mut self, key: Vec<u8>) -> SpydResult<bool> {
        if self.seen.contains(&key) {
            return Ok(false);
        }
        let size = key.len() + 48;
        self.runtime.budget.take(size)?;
        self.held += size;
        self.seen.insert(key);
        Ok(true)
    }

    fn remember_other(&mut self, key: Vec<u8>) -> SpydResult<()> {
        if let Some(count) = self.other.get_mut(&key) {
            *count = count.saturating_add(1);
            return Ok(());
        }
        let size = key.len() + 64;
        self.runtime.budget.take(size)?;
        self.held += size;
        self.other.insert(key, 1);
        Ok(())
    }

    fn take_other(&mut self, key: &[u8]) -> bool {
        let Some(count) = self.other.get_mut(key) else {
            return false;
        };
        if *count == 0 {
            return false;
        }
        *count -= 1;
        true
    }
}

impl Operator for SetOperationOperator<'_> {
    fn next(&mut self) -> SpydResult<Option<Row>> {
        match self.operator {
            SetOperator::UnionAll | SetOperator::Union => loop {
                let row = if self.on_right {
                    match &mut self.right {
                        Some(right) => right.next()?,
                        None => None,
                    }
                } else {
                    match self.left.next()? {
                        Some(row) => Some(row),
                        None => {
                            self.on_right = true;
                            continue;
                        }
                    }
                };
                let Some(row) = row else {
                    return Ok(None);
                };
                if self.operator == SetOperator::UnionAll
                    || self.remember(row_key(&row, &self.collations))?
                {
                    return Ok(Some(row));
                }
            },
            SetOperator::Intersect
            | SetOperator::IntersectAll
            | SetOperator::Except
            | SetOperator::ExceptAll => {
                if let Some(mut right) = self.right.take() {
                    while let Some(row) = right.next()? {
                        self.remember_other(row_key(&row, &self.collations))?;
                    }
                }
                while let Some(row) = self.left.next()? {
                    let key = row_key(&row, &self.collations);
                    match self.operator {
                        SetOperator::Intersect => {
                            let wanted = self.other.contains_key(&key);
                            if wanted && self.remember(key)? {
                                return Ok(Some(row));
                            }
                        }
                        SetOperator::Except => {
                            let wanted = !self.other.contains_key(&key);
                            if wanted && self.remember(key)? {
                                return Ok(Some(row));
                            }
                        }
                        SetOperator::IntersectAll => {
                            if self.take_other(&key) {
                                return Ok(Some(row));
                            }
                        }
                        SetOperator::ExceptAll => {
                            if !self.take_other(&key) {
                                return Ok(Some(row));
                            }
                        }
                        SetOperator::Union | SetOperator::UnionAll => unreachable!(),
                    }
                }
                Ok(None)
            }
        }
    }
}

impl Drop for SetOperationOperator<'_> {
    fn drop(&mut self) {
        self.runtime.budget.give_back(self.held);
    }
}

// --------------------------------------------------------------- recursion

/// Runs the fixed point of a recursive common table expression.
///
/// The rows of the base term are read first, and every later round runs the
/// recursive term with the rows of the previous round bound to its work table.
/// A round that adds no row ends the recursion. With `union` a row that an
/// earlier round produced is dropped before it is added, so a definition that
/// comes back to a row it already has terminates; `union all` keeps every row
/// and relies on the term itself to stop.
///
/// The whole result is held, because every round reads the rows of the one
/// before it and the rows leave the operator after the recursion ends. The
/// rows are charged to the budget of the statement, and the bounds
/// [`MAX_RECURSIVE_ROWS`] and [`MAX_RECURSIVE_ITERATIONS`] stop a definition
/// that never reaches a fixed point.
struct RecursiveOperator<'a> {
    runtime: &'a Runtime<'a>,
    name: &'a str,
    working: u32,
    base: &'a Plan,
    step: &'a Plan,
    distinct: bool,
    rows: VecDeque<Row>,
    /// The collation of every column of the rows of the definition.
    collations: Vec<Collation>,
    /// The keys of the rows that the definition produced, for `union`.
    seen: HashSet<Vec<u8>>,
    done: bool,
    held: usize,
}

impl RecursiveOperator<'_> {
    /// Add a row to the result, unless `union` has already produced it.
    fn add(&mut self, rows: &mut Vec<Row>, row: Row) -> SpydResult<()> {
        if self.distinct {
            let key = row_key(&row, &self.collations);
            if self.seen.contains(&key) {
                return Ok(());
            }
            let size = key.len() + 48;
            self.runtime.budget.take(size)?;
            self.held += size;
            self.seen.insert(key);
        }
        if rows.len() >= MAX_RECURSIVE_ROWS {
            return Err(QueryError::ResourceBudgetExceeded(format!(
                "the recursive common table expression `{}` produces more than \
                 {MAX_RECURSIVE_ROWS} rows; add a condition that ends the recursion, or narrow the \
                 rows of its recursive term with `where`",
                self.name
            ))
            .into());
        }
        let size = row_size(&row);
        self.runtime.budget.take(size)?;
        self.held += size;
        rows.push(row);
        Ok(())
    }

    /// Run one round of the recursive term over the rows of the previous one
    /// and return how many rows it added.
    fn round(&mut self, rows: &mut Vec<Row>, current: &[Row]) -> SpydResult<usize> {
        let plan = bind_work_table(self.step, self.working, current);
        let mut produced = 0usize;
        {
            let mut step = open(&plan, self.runtime)?;
            while let Some(row) = step.next()? {
                self.runtime.budget.check_deadline()?;
                let before = rows.len();
                self.add(rows, row)?;
                if rows.len() != before {
                    produced += 1;
                }
            }
        }
        Ok(produced)
    }

    /// Evaluate the recursion to its fixed point.
    fn run(&mut self) -> SpydResult<()> {
        self.done = true;
        let mut rows: Vec<Row> = Vec::new();
        // The rows that the recursion starts from.
        {
            let mut base = open(self.base, self.runtime)?;
            while let Some(row) = base.next()? {
                self.runtime.budget.check_deadline()?;
                self.add(&mut rows, row)?;
            }
        }
        // The first row of the round that the next iteration reads.
        let mut start = 0usize;
        let mut iterations = 0usize;
        loop {
            if start == rows.len() {
                break;
            }
            iterations += 1;
            if iterations > MAX_RECURSIVE_ITERATIONS {
                return Err(QueryError::ResourceBudgetExceeded(format!(
                    "the recursive common table expression `{}` did not reach a fixed point within \
                     {MAX_RECURSIVE_ITERATIONS} rounds; add a condition that ends the recursion, \
                     or narrow the rows of its recursive term with `where`",
                    self.name
                ))
                .into());
            }
            self.runtime.budget.check_deadline()?;
            // The rows of the previous round, which the recursive term reads
            // through its work table.
            let current: Vec<Row> = rows[start..].to_vec();
            let bytes: usize = current.iter().map(|row| row_size(row)).sum();
            self.runtime.budget.take(bytes)?;
            let produced = self.round(&mut rows, &current);
            self.runtime.budget.give_back(bytes);
            let produced = produced?;
            if produced == 0 {
                break;
            }
            start = rows.len() - produced;
        }
        self.rows = rows.into();
        Ok(())
    }
}

impl Operator for RecursiveOperator<'_> {
    fn next(&mut self) -> SpydResult<Option<Row>> {
        if !self.done {
            self.run()?;
        }
        let Some(row) = self.rows.pop_front() else {
            return Ok(None);
        };
        let size = row_size(&row);
        self.runtime.budget.give_back(size);
        self.held = self.held.saturating_sub(size);
        Ok(Some(row))
    }
}

impl Drop for RecursiveOperator<'_> {
    fn drop(&mut self) {
        self.runtime.budget.give_back(self.held);
    }
}

/// Replace the work table of the recursive definition `working` with the rows
/// of the previous round.
///
/// The step is a plan of its own, opened once per round, so the rows are
/// bound by rewriting it into a plan of known rows. The rewrite matches the
/// identity of the definition: a recursive definition nested inside the term
/// of another one keeps its own, unbound work table.
fn bind_work_table(plan: &Plan, working: u32, rows: &[Row]) -> Plan {
    match plan {
        Plan::WorkingTable { recursive, columns } if *recursive == working => Plan::Values {
            columns: columns.clone(),
            rows: rows.to_vec(),
        },
        Plan::WorkingTable { .. }
        | Plan::Scan(_)
        | Plan::Values { .. }
        | Plan::External { .. }
        | Plan::TableFunction { .. } => plan.clone(),
        Plan::LockRows { input, targets } => Plan::LockRows {
            input: Box::new(bind_work_table(input, working, rows)),
            targets: targets.clone(),
        },
        Plan::Filter { input, condition } => Plan::Filter {
            input: Box::new(bind_work_table(input, working, rows)),
            condition: condition.clone(),
        },
        Plan::Project {
            input,
            expressions,
            columns,
        } => Plan::Project {
            input: Box::new(bind_work_table(input, working, rows)),
            expressions: expressions.clone(),
            columns: columns.clone(),
        },
        Plan::Walk {
            input,
            edges,
            from,
            to,
            weight,
            direction,
            start,
            hops,
            graph_index,
            columns,
        } => Plan::Walk {
            input: Box::new(bind_work_table(input, working, rows)),
            edges: Box::new(bind_work_table(edges, working, rows)),
            from: *from,
            to: *to,
            weight: *weight,
            direction: *direction,
            start: start.clone(),
            hops: hops.clone(),
            graph_index: graph_index.clone(),
            columns: columns.clone(),
        },
        Plan::GraphAlgo {
            input,
            edges,
            from,
            to,
            algo,
            graph_index,
            columns,
        } => Plan::GraphAlgo {
            input: Box::new(bind_work_table(input, working, rows)),
            edges: Box::new(bind_work_table(edges, working, rows)),
            from: *from,
            to: *to,
            algo: algo.clone(),
            graph_index: graph_index.clone(),
            columns: columns.clone(),
        },
        Plan::Unnest {
            input,
            expression,
            column,
            columns,
        } => Plan::Unnest {
            input: Box::new(bind_work_table(input, working, rows)),
            expression: expression.clone(),
            column: column.clone(),
            columns: columns.clone(),
        },
        Plan::Sort { input, keys, limit } => Plan::Sort {
            input: Box::new(bind_work_table(input, working, rows)),
            keys: keys.clone(),
            limit: limit.clone(),
        },
        Plan::Limit { input, skip, take } => Plan::Limit {
            input: Box::new(bind_work_table(input, working, rows)),
            skip: skip.clone(),
            take: take.clone(),
        },
        Plan::Distinct { input } => Plan::Distinct {
            input: Box::new(bind_work_table(input, working, rows)),
        },
        Plan::Count { input, column } => Plan::Count {
            input: Box::new(bind_work_table(input, working, rows)),
            column: column.clone(),
        },
        Plan::Aggregate {
            input,
            group,
            sets,
            aggregates,
            columns,
        } => Plan::Aggregate {
            input: Box::new(bind_work_table(input, working, rows)),
            group: group.clone(),
            sets: sets.clone(),
            aggregates: aggregates.clone(),
            columns: columns.clone(),
        },
        Plan::Window {
            input,
            functions,
            columns,
        } => Plan::Window {
            input: Box::new(bind_work_table(input, working, rows)),
            functions: functions.clone(),
            columns: columns.clone(),
        },
        Plan::Join {
            left,
            right,
            kind,
            condition,
            equal,
            columns,
        } => Plan::Join {
            left: Box::new(bind_work_table(left, working, rows)),
            right: Box::new(bind_work_table(right, working, rows)),
            kind: *kind,
            condition: condition.clone(),
            equal: equal.clone(),
            columns: columns.clone(),
        },
        Plan::SetOperation {
            left,
            right,
            operator,
        } => Plan::SetOperation {
            left: Box::new(bind_work_table(left, working, rows)),
            right: Box::new(bind_work_table(right, working, rows)),
            operator: *operator,
        },
        Plan::Recursive {
            name,
            working: inner,
            base,
            step,
            distinct,
            columns,
        } => Plan::Recursive {
            name: name.clone(),
            working: *inner,
            base: Box::new(bind_work_table(base, working, rows)),
            step: Box::new(bind_work_table(step, working, rows)),
            distinct: *distinct,
            columns: columns.clone(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounds_widen_and_never_narrow() {
        let as_value = |bound: Bound| match bound {
            Bound::Value(value) => Some(value),
            _ => None,
        };
        let u16_ = DataType::U16;
        // `> 25.5` reads from 25, `< 25.5` up to 26, and `== 25.5` nothing.
        assert_eq!(
            as_value(bound_of(&Value::F64(25.5), &u16_, Side::Low)),
            Some(Value::U16(25))
        );
        assert_eq!(
            as_value(bound_of(&Value::F64(25.5), &u16_, Side::High)),
            Some(Value::U16(26))
        );
        assert!(matches!(
            bound_of(&Value::F64(25.5), &u16_, Side::Equal),
            Bound::Empty
        ));
        // Out of the range of the field: open on the near side, empty on the far.
        assert!(matches!(
            bound_of(&Value::I64(-1), &u16_, Side::Low),
            Bound::Open
        ));
        assert!(matches!(
            bound_of(&Value::I64(-1), &u16_, Side::High),
            Bound::Empty
        ));
        assert!(matches!(
            bound_of(&Value::I64(70_000), &u16_, Side::High),
            Bound::Open
        ));
        assert!(matches!(
            bound_of(&Value::I64(70_000), &u16_, Side::Low),
            Bound::Empty
        ));
        assert!(matches!(
            bound_of(&Value::Null, &u16_, Side::Low),
            Bound::Empty
        ));
        // An integer that a float cannot hold widens by one step.
        let huge = Value::I64(9_007_199_254_740_993);
        let low = as_value(bound_of(&huge, &DataType::F64, Side::Low)).unwrap();
        assert!(matches!(low, Value::F64(float) if float < 9_007_199_254_740_993.0_f64));
        // A decimal bound outside the precision of its field.
        let money = DataType::Decimal {
            precision: 4,
            scale: 2,
        };
        assert!(matches!(
            bound_of(&Value::I64(100), &money, Side::Low),
            Bound::Empty
        ));
        assert_eq!(
            as_value(bound_of(
                &Value::Decimal {
                    mantissa: 1_005,
                    scale: 3
                },
                &money,
                Side::Low
            )),
            Some(Value::Decimal {
                mantissa: 100,
                scale: 2
            })
        );
    }

    fn kernel_aggregate(function: AggregateFunction, output: DataType) -> Aggregate {
        Aggregate {
            kind: AggregateKind::Exact(function),
            argument: None,
            distinct: false,
            output,
            user_defined: None,
        }
    }

    /// A sketch over the values `0..count`, encoded exactly as the aggregate
    /// encodes a value of a `u64` column.
    fn distinct_sketch(count: u64) -> HyperLogLog {
        let mut sketch = HyperLogLog::new();
        for value in 0..count {
            let mut encoded = Vec::new();
            group_key_with(&mut encoded, &Value::U64(value), Collation::Binary);
            sketch.add(&encoded);
        }
        sketch
    }

    #[test]
    fn an_approximate_distinct_count_is_within_its_documented_error() {
        for count in [0u64, 1, 2, 10, 100, 1_000, 10_000, 100_000] {
            let estimate = distinct_sketch(count).estimate();
            if count < 100 {
                // Linear counting is at its most accurate over a handful of
                // values; it is not asked to be exact, but a small count is
                // never off by more than one.
                assert!(
                    estimate.abs_diff(count) <= 1,
                    "{count} distinct values were estimated as {estimate}"
                );
                continue;
            }
            let error = (estimate as f64 - count as f64).abs() / count as f64;
            // The standard deviation is 1.63%, so 5% is three of them.
            assert!(
                error < 0.05,
                "{count} distinct values were estimated as {estimate} ({:.1}% off)",
                error * 100.0
            );
        }
    }

    #[test]
    fn an_approximate_distinct_sketch_merges_into_the_single_pass_sketch() {
        let whole = distinct_sketch(20_000);
        let mut merged = distinct_sketch(7_000);
        merged.merge(&distinct_sketch(20_000));
        assert_eq!(merged.registers, whole.registers);
        assert_eq!(merged.estimate(), whole.estimate());
        // Merging is commutative: the same registers from either side.
        let mut backwards = distinct_sketch(20_000);
        backwards.merge(&distinct_sketch(7_000));
        assert_eq!(backwards.registers, whole.registers);
    }

    #[test]
    fn an_approximate_distinct_sketch_holds_a_bounded_memory() {
        let sketch = distinct_sketch(200_000);
        assert_eq!(sketch.registers.len(), HLL_REGISTERS);
        assert_eq!(HyperLogLog::BYTES, 4 * 1024);
        // Two values that the collation cannot tell apart count once.
        let mut nocase = HyperLogLog::new();
        for text in ["Son", "son", "SON", "other"] {
            let mut encoded = Vec::new();
            group_key_with(&mut encoded, &Value::String(text.into()), Collation::Nocase);
            nocase.add(&encoded);
        }
        assert_eq!(nocase.estimate(), 2);
        // An empty sketch counts nothing.
        assert_eq!(HyperLogLog::new().estimate(), 0);
    }

    /// The values `0..count`, in an order that is not the order of their rank,
    /// so a digest cannot pass by accident on sorted input.
    fn shuffled_values(count: u64) -> Vec<f64> {
        let mut values = Vec::with_capacity(count as usize);
        let mut state = 0x2545_f491_4f6c_dd1du64;
        let mut base: Vec<u64> = (0..count).collect();
        for index in (1..base.len()).rev() {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let swap = (state % (index as u64 + 1)) as usize;
            base.swap(index, swap);
        }
        values.extend(base.into_iter().map(|value| value as f64 + 1.0));
        values
    }

    #[test]
    fn a_percentile_is_exact_while_the_digest_holds_each_value() {
        let mut digest = QuantileDigest::new();
        for value in shuffled_values(100) {
            digest.add(value);
        }
        for (fraction, expected) in [(0.0, 1.0), (0.25, 25.0), (0.5, 50.0), (0.99, 99.0)] {
            assert_eq!(digest.quantile(fraction), Some(expected), "{fraction}");
        }
        // A digest of one value answers with it, and an empty digest has no
        // value to answer with.
        let mut single = QuantileDigest::new();
        single.add(7.5);
        assert_eq!(single.quantile(0.5), Some(7.5));
        assert_eq!(QuantileDigest::new().quantile(0.5), None);
        // A value that is not finite has no rank, and it is skipped like null.
        let mut unordered = QuantileDigest::new();
        unordered.add(f64::NAN);
        unordered.add(3.0);
        assert_eq!(unordered.quantile(0.5), Some(3.0));
        assert_eq!(unordered.total, 1);
    }

    #[test]
    fn a_percentile_stays_within_its_documented_rank_error() {
        let count = 10_000u64;
        let mut digest = QuantileDigest::new();
        for value in shuffled_values(count) {
            digest.add(value);
        }
        // The bound of the digest: every centroid holds at most
        // `max(1, 2 * total / 200)` values.
        let bound = (2 * count / QUANTILE_COMPRESSION).max(1);
        assert!(
            digest
                .centroids
                .iter()
                .all(|centroid| centroid.weight <= bound),
            "a centroid holds more than {bound} values"
        );
        // The ends of the order are exact, because the digest keeps them.
        assert_eq!(digest.quantile(0.0), Some(1.0));
        assert_eq!(digest.quantile(1.0), Some(count as f64));
        for fraction in [0.1, 0.25, 0.5, 0.75, 0.9, 0.999] {
            let estimate = digest.quantile(fraction).expect("a value");
            // The rank of the answer among the true values: `shuffled_values`
            // holds the value `i + 1` at the rank `i + 1`.
            let rank = estimate as u64;
            let target = (fraction * (count - 1) as f64).floor() as u64 + 1;
            assert!(
                rank.abs_diff(target) <= bound,
                "the {fraction} quantile was {estimate} at rank {rank}, and the rank is {target}"
            );
        }
    }

    #[test]
    fn a_percentile_digest_holds_a_bounded_memory_and_merges() {
        let count = 100_000u64;
        let mut digest = QuantileDigest::new();
        for value in shuffled_values(count) {
            digest.add(value);
        }
        assert!(
            digest.centroids.len() <= QUANTILE_MAX_CENTROIDS,
            "{} centroids",
            digest.centroids.len()
        );
        assert!(digest.buffer.len() < QUANTILE_BUFFER);
        assert_eq!(QuantileDigest::BYTES, 201 * 16 + 400 * 8 + 16);
        // Two digests merge into one that still respects the bound, and whose
        // answer stays inside the rank error of the whole input.
        let mut left = QuantileDigest::new();
        for value in shuffled_values(count).into_iter().take(count as usize / 2) {
            left.add(value);
        }
        let mut right = QuantileDigest::new();
        for value in shuffled_values(count).into_iter().skip(count as usize / 2) {
            right.add(value);
        }
        left.merge(right);
        assert!(left.centroids.len() <= QUANTILE_MAX_CENTROIDS);
        assert_eq!(left.total, count);
        let bound = (2 * count / QUANTILE_COMPRESSION).max(1);
        let median = left.quantile(0.5).expect("a median");
        assert!(
            (median - 50_000.0).abs() <= bound as f64,
            "the merged median was {median}"
        );
        assert_eq!(left.quantile(0.0), Some(1.0));
        assert_eq!(left.quantile(1.0), Some(count as f64));
    }

    #[test]
    fn the_approximate_accumulators_survive_the_spill_encoding() {
        let distinct = Aggregate {
            kind: AggregateKind::ApproxCountDistinct,
            argument: None,
            distinct: false,
            output: DataType::U64,
            user_defined: None,
        };
        let percentile = Aggregate {
            kind: AggregateKind::ApproxPercentile { fraction: 0.5 },
            argument: None,
            distinct: false,
            output: DataType::F64,
            user_defined: None,
        };
        let mut sketch = Accumulator::new(&distinct);
        let mut digest = Accumulator::new(&percentile);
        for value in 0..1_000u64 {
            sketch
                .add(&distinct, Collation::Binary, Some(&Value::U64(value)), 0)
                .unwrap();
            digest
                .add(
                    &percentile,
                    Collation::Binary,
                    Some(&Value::F64(value as f64)),
                    0,
                )
                .unwrap();
        }
        let encoded = serde_json::to_vec(&(sketch.clone(), digest.clone())).unwrap();
        let (sketch_back, digest_back): (Accumulator, Accumulator) =
            serde_json::from_slice(&encoded).unwrap();
        assert_eq!(
            sketch_back.finish(&distinct, 0).unwrap(),
            sketch.finish(&distinct, 0).unwrap()
        );
        assert_eq!(
            digest_back.finish(&percentile, 0).unwrap(),
            digest.finish(&percentile, 0).unwrap()
        );
        // A null value is not a value of either sketch.
        let mut empty = Accumulator::new(&distinct);
        empty
            .add(&distinct, Collation::Binary, Some(&Value::Null), 0)
            .unwrap();
        empty.add(&distinct, Collation::Binary, None, 0).unwrap();
        assert_eq!(empty.finish(&distinct, 0).unwrap(), Value::U64(0));
        let mut none = Accumulator::new(&percentile);
        none.add(&percentile, Collation::Binary, Some(&Value::Null), 0)
            .unwrap();
        assert_eq!(none.finish(&percentile, 0).unwrap(), Value::Null);
    }

    fn signed_column(values: &[Option<i64>]) -> Vec<Value> {
        values
            .iter()
            .map(|value| value.map_or(Value::Null, Value::I64))
            .collect()
    }

    fn float_column(values: &[Option<f64>]) -> Vec<Value> {
        values
            .iter()
            .map(|value| value.map_or(Value::Null, Value::F64))
            .collect()
    }

    #[test]
    fn a_column_kernel_sums_only_visible_non_null_rows() {
        let column = signed_column(&[Some(10), None, Some(-4), Some(7), Some(2)]);
        let mask = [1u8, 1, 1, 0, 1];
        let (values, present) = kernel_column(&column, &mask).expect("a signed column");
        assert!(matches!(values, KernelValues::Signed(_)));
        assert_eq!(present, vec![1, 0, 1, 0, 1]);
        match sum_partial(
            &kernel_aggregate(AggregateFunction::Sum, DataType::I64),
            &values,
            &present,
            0,
        ) {
            Some(Accumulator::Exact { sum, scale, count }) => {
                assert_eq!((sum, scale, count), (8, 0, 3));
            }
            _ => panic!("the kernel did not produce an exact sum"),
        }
        let minimum = extreme_partial(
            &kernel_aggregate(AggregateFunction::Min, DataType::I64),
            &values,
            &present,
            true,
        );
        assert!(matches!(
            minimum,
            Accumulator::Extreme(Some(Value::I64(-4)))
        ));
    }

    #[test]
    fn a_column_kernel_counts_and_reads_an_empty_column() {
        let column = signed_column(&[Some(1), None, Some(3), Some(4)]);
        match count_partial(&column, &[1u8, 1, 0, 1]) {
            Accumulator::Count(count) => assert_eq!(count, 2),
            _ => panic!("count produced another accumulator"),
        }
        assert!(matches!(
            sum_partial(
                &kernel_aggregate(AggregateFunction::Sum, DataType::I64),
                &KernelValues::Null,
                &[],
                0
            ),
            Some(Accumulator::Exact { count: 0, .. })
        ));
        assert!(matches!(
            extreme_partial(
                &kernel_aggregate(AggregateFunction::Min, DataType::I64),
                &KernelValues::Null,
                &[],
                true
            ),
            Accumulator::Extreme(None)
        ));
    }

    #[test]
    fn an_integer_sum_that_leaves_the_kernel_keeps_the_exact_accumulator() {
        let column = signed_column(&[Some(i64::MAX), Some(1)]);
        let (values, present) = kernel_column(&column, &[1, 1]).expect("a signed column");
        assert!(
            sum_partial(
                &kernel_aggregate(AggregateFunction::Sum, DataType::I64),
                &values,
                &present,
                0
            )
            .is_none()
        );
    }

    #[test]
    fn a_float_sum_is_kept_only_while_every_addition_is_exact() {
        let sum = kernel_aggregate(AggregateFunction::Sum, DataType::F64);
        let exact = float_column(&[Some(2.0), None, Some(-1.0), Some(4.0)]);
        let (values, present) = kernel_column(&exact, &[1, 1, 1, 1]).expect("a finite column");
        match sum_partial(&sum, &values, &present, 0) {
            Some(Accumulator::Float { sum, count }) => assert_eq!((sum, count), (5.0, 3)),
            _ => panic!("the kernel did not produce a float sum"),
        }
        // A fraction would make the lane order visible, so the row
        // accumulator keeps the value.
        let fractional = float_column(&[Some(0.5), Some(1.5)]);
        let (values, present) = kernel_column(&fractional, &[1, 1]).expect("a finite column");
        assert!(sum_partial(&sum, &values, &present, 0).is_none());
        // So does a value beyond the exact integer bound, or a group that has
        // already added more values than the bound allows.
        let huge = float_column(&[Some(1e300)]);
        let (values, present) = kernel_column(&huge, &[1]).expect("a finite column");
        assert!(sum_partial(&sum, &values, &present, 0).is_none());
        let (values, present) = kernel_column(&exact, &[1, 1, 1, 1]).expect("a finite column");
        assert!(sum_partial(&sum, &values, &present, EXACT_FLOAT_COUNT).is_none());
        // NaN and the infinities keep the row accumulator and its semantics.
        for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let column = float_column(&[Some(1.0), Some(value)]);
            assert!(kernel_column(&column, &[1, 1]).is_none(), "{value}");
        }
    }

    #[test]
    fn an_integer_average_keeps_the_row_accumulator_until_it_is_exact() {
        let average = kernel_aggregate(AggregateFunction::Avg, DataType::F64);
        let small = signed_column(&[Some(1), Some(2), Some(3)]);
        let (values, present) = kernel_column(&small, &[1, 1, 1]).expect("a signed column");
        match sum_partial(&average, &values, &present, 0) {
            Some(Accumulator::Float { sum, count }) => assert_eq!((sum, count), (6.0, 3)),
            _ => panic!("the kernel did not produce an integer average"),
        }
        let huge = signed_column(&[Some(i64::MAX)]);
        let (values, present) = kernel_column(&huge, &[1]).expect("a signed column");
        assert!(sum_partial(&average, &values, &present, 0).is_none());
    }

    #[test]
    fn a_columnar_distinct_reads_only_an_unobstructed_full_column_scan() {
        let directory = tempfile::TempDir::new().unwrap();
        let mut config = spyd_core::config::SpydConfig::default();
        config.storage.data_dir = directory.path().to_path_buf();
        let database = crate::Database::open(&config).unwrap();
        database
            .execute(
                "create collection distinct_gate {
                    id: u64 primary,
                    grp: u64,
                    note: text,
                    store column for (id, grp, note)
                }",
            )
            .unwrap();
        database
            .execute("create index by_grp on distinct_gate (grp)")
            .unwrap();
        database
            .execute("create collection distinct_gate_rows { id: u64 primary, grp: u64 }")
            .unwrap();
        let catalog = database.catalog();
        let collection = Arc::clone(catalog.collection_str("distinct_gate").unwrap());
        let Plan::Scan(scan) = crate::analyzer::scan_of(collection.clone()) else {
            panic!("a collection source is a scan");
        };
        assert!(columnar_distinct_scan(&scan, true));
        assert!(
            !columnar_distinct_scan(&scan, false),
            "the switch turns the fast path off"
        );

        let rows = Arc::clone(catalog.collection_str("distinct_gate_rows").unwrap());
        let Plan::Scan(row_scan) = crate::analyzer::scan_of(rows) else {
            panic!("a collection source is a scan");
        };
        assert!(
            !columnar_distinct_scan(&row_scan, true),
            "a row store has no columns to read"
        );

        let literal = || Expr::Literal(Value::Bool(true));
        let mut filtered = (*scan).clone();
        filtered.filter = Some(literal());
        assert!(!columnar_distinct_scan(&filtered, true), "a filter");

        let mut secured = (*scan).clone();
        secured.security_filter = Some(literal());
        assert!(!columnar_distinct_scan(&secured, true), "a row policy");

        let mut masked = (*scan).clone();
        masked.masks.push((2, literal()));
        assert!(!columnar_distinct_scan(&masked, true), "a mask");

        let mut audited = (*scan).clone();
        audited.audit_rules.push(crate::plan::AuditRule {
            decision: crate::plan::PolicyDecision::new("gate", "distinct_gate", RuleAction::Audit),
            condition: literal(),
            log: None,
        });
        assert!(!columnar_distinct_scan(&audited, true), "an audit rule");

        let mut hinted = (*scan).clone();
        hinted.hint_index = Some("by_grp".to_owned());
        assert!(!columnar_distinct_scan(&hinted, true), "an index hint");

        let mut materialized = (*scan).clone();
        materialized.materialized = Some(crate::plan::MaterializedScan {
            view: "gate_view".to_owned(),
            storage: 1,
            generation: 1,
        });
        assert!(
            !columnar_distinct_scan(&materialized, true),
            "a materialized view"
        );

        let mut partial = (*scan).clone();
        partial.needed[2] = false;
        assert!(
            !columnar_distinct_scan(&partial, true),
            "a partial column decode"
        );

        let mut indexed = (*scan).clone();
        indexed.access = Access::Index {
            index: collection.index("by_grp").cloned().expect("the index"),
            range: KeyRange::default(),
        };
        assert!(!columnar_distinct_scan(&indexed, true), "an index scan");

        let mut ranged = (*scan).clone();
        ranged.access = Access::Primary(KeyRange::default());
        assert!(
            !columnar_distinct_scan(&ranged, true),
            "a primary-key scan is not a full scan"
        );
    }
}
