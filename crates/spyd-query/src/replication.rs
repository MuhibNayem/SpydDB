//! Asynchronous log-shipping replication spine.
//!
//! Phase 1 needs a storage-level replication primitive, but full consensus,
//! leader election, and automatic failover belong to Phase 9. This module
//! ships an initial base backup plus refreshed WAL segments to a standby
//! directory. Promotion restores the standby at an exact LSN.
//!
//! The contract is intentionally explicit:
//! - one primary writer;
//! - asynchronous shipping, so RPO is bounded by the archive interval;
//! - manual promotion, not automatic failover;
//! - no multi-writer or split-brain protection. Those are Phase 9 work.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use parking_lot::Mutex;
use std::time::Duration;

use serde::Deserialize;
use spyd_core::{SpydError, SpydResult};

use crate::{Database, WalArchiveHandle};

/// A shipped standby image.
pub struct ReplicationSpine {
    base: PathBuf,
    archive: PathBuf,
    _archiver: WalArchiveHandle,
}

/// What the standby has received.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplicationStatus {
    /// Commit sequence in the base backup.
    pub base_sequence: u64,
    /// WAL position in the base backup.
    pub base_lsn: u64,
    /// Last WAL position in the refreshed archive.
    pub archived_lsn: u64,
    /// Retention floor recorded by the base backup.
    pub floor: u64,
}

#[derive(Deserialize)]
struct BaseManifest {
    sequence: u64,
    #[serde(default)]
    lsn: u64,
    #[serde(default)]
    floor: u64,
}

#[derive(Deserialize)]
struct ArchiveManifest {
    last_lsn: u64,
}

impl ReplicationSpine {
    /// Path of the immutable base image.
    pub fn base_directory(&self) -> &Path {
        &self.base
    }

    /// Path of the refreshed WAL archive.
    pub fn archive_directory(&self) -> &Path {
        &self.archive
    }

    /// Read the standby's current position.
    pub fn status(&self) -> SpydResult<ReplicationStatus> {
        replication_status(self.base.parent().unwrap_or(Path::new(".")))
    }
}

/// Start shipping a base image and refreshed WAL to `destination`.
///
/// The destination layout is `destination/base` and `destination/wal`. The
/// base image is created once; later calls only refresh the archive. The
/// archive thread is stopped when the returned handle is dropped.
pub fn start_replication_spine(
    database: &Arc<Database>,
    destination: PathBuf,
    interval: Duration,
) -> SpydResult<ReplicationSpine> {
    if interval.is_zero() {
        return Err(SpydError::InvalidArgument(
            "the replication interval must be positive".to_owned(),
        ));
    }
    if destination.starts_with(database.data_directory())
        || database.data_directory().starts_with(&destination)
    {
        return Err(SpydError::InvalidArgument(
            "the replication destination cannot contain or be inside the store".to_owned(),
        ));
    }
    let base = destination.join("base");
    let archive = destination.join("wal");
    spyd_storage::security::create_private_directory(&destination)?;
    if !base.join("backup.json").is_file() {
        if base.exists()
            && std::fs::read_dir(&base)
                .map_err(|error| SpydError::Internal(error.to_string()))?
                .next()
                .is_some()
        {
            return Err(SpydError::Internal(
                "the replication base directory is not empty and has no backup manifest".to_owned(),
            ));
        }
        database.backup_to(&base)?;
    }
    let archiver = database.start_wal_archiver(archive.clone(), interval)?;
    Ok(ReplicationSpine {
        base,
        archive,
        _archiver: archiver,
    })
}

/// Read the shipped position without opening or promoting the standby.
pub fn replication_status(destination: &Path) -> SpydResult<ReplicationStatus> {
    let base: BaseManifest = serde_json::from_slice(
        &std::fs::read(destination.join("base").join("backup.json")).map_err(|error| {
            SpydError::Internal(format!(
                "the replication base manifest cannot be read: {error}"
            ))
        })?,
    )
    .map_err(|error| SpydError::Internal(format!("the base manifest is damaged: {error}")))?;
    let archived_lsn = match std::fs::read(destination.join("wal").join("wal.json")) {
        Ok(bytes) => {
            let archive: ArchiveManifest = serde_json::from_slice(&bytes).map_err(|error| {
                SpydError::Internal(format!("the archive manifest is damaged: {error}"))
            })?;
            archive.last_lsn
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => base.lsn,
        Err(error) => {
            return Err(SpydError::Internal(format!(
                "the replication archive manifest cannot be read: {error}"
            )));
        }
    };
    Ok(ReplicationStatus {
        base_sequence: base.sequence,
        base_lsn: base.lsn,
        archived_lsn,
        floor: base.floor,
    })
}

/// Promote a shipped standby into a new data directory at `target_lsn`.
///
/// This is a deliberate manual operation. It does not fence an old primary;
/// operators must stop the primary before promoting, or Phase 9 fencing must
/// be used when it exists.
pub fn promote_replica(
    destination: &Path,
    target: &Path,
    target_lsn: u64,
    config: &spyd_core::config::SpydConfig,
) -> SpydResult<Database> {
    let status = replication_status(destination)?;
    if target_lsn < status.base_lsn {
        return Err(SpydError::InvalidArgument(format!(
            "the promotion target {target_lsn} is before the base LSN {}",
            status.base_lsn
        )));
    }
    if target_lsn > status.archived_lsn {
        return Err(SpydError::InvalidArgument(format!(
            "the promotion target {target_lsn} is after the archived LSN {}; the standby is behind",
            status.archived_lsn
        )));
    }
    Database::restore_to_lsn(
        &destination.join("base"),
        &destination.join("wal"),
        target,
        target_lsn,
        config,
    )
}

/// Policy governing retry backoff, circuit breaking, and scratch disk budget
/// for a [`ReplicaFollower`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FollowerPolicy {
    /// Upper bound on exponential backoff between consecutive catch-up failures.
    pub max_backoff: Duration,
    /// Number of consecutive catch-up failures before the circuit breaker trips
    /// and marks the follower stalled. Zero disables the circuit breaker (it
    /// still backs off up to `max_backoff`).
    pub max_consecutive_failures: u32,
    /// Maximum bytes a fallback full-store rebuild may consume in `scratch`.
    /// Zero means no explicit cap beyond filesystem free space and
    /// `config.storage.reserve_bytes`.
    pub max_scratch_bytes: u64,
}

impl Default for FollowerPolicy {
    fn default() -> Self {
        Self {
            max_backoff: Duration::from_secs(60),
            max_consecutive_failures: 10,
            max_scratch_bytes: 0,
        }
    }
}

/// Health and progress snapshot of a running [`ReplicaFollower`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FollowerStatus {
    /// Last primary LSN successfully applied to the replica.
    pub applied_lsn: u64,
    /// Latest primary LSN observed in the archive (0 if none observed yet).
    pub target_lsn: u64,
    /// Number of consecutive catch-up failures since the last success.
    pub consecutive_failures: u32,
    /// True once the failure circuit breaker has tripped and the follower is
    /// stalled waiting for operator intervention.
    pub stalled: bool,
    /// Most recent catch-up error, if the follower is currently failing or
    /// stalled.
    pub last_error: Option<String>,
    /// Number of catch-ups applied incrementally from WAL without rebuilding.
    pub incremental_applies: u64,
    /// Total WAL records applied incrementally without rebuilding.
    pub incremental_records_applied: u64,
    /// Number of catch-ups that required a full base + WAL store rebuild.
    pub full_rebuilds: u64,
}

/// Read-only handle for observing a running [`ReplicaFollower`]'s health and
/// progress (for example from a `/metrics` endpoint).
#[derive(Clone)]
pub struct FollowerMonitor {
    status: Arc<Mutex<FollowerStatus>>,
}

impl FollowerMonitor {
    /// Snapshot of the follower's current status.
    pub fn status(&self) -> FollowerStatus {
        self.status.lock().clone()
    }
}

/// A replica that keeps up with the primary as it writes.
///
/// The follower watches the WAL archive the primary ships to and applies new
/// records incrementally to the live store in O(delta WAL), refreshing the
/// catalog, commit clock, and query caches in place. It falls back to a full
/// base + WAL rebuild only when the WAL gap exceeds archive retention (or when
/// the replica engine is read-only), enforcing a pre-copy disk-space budget and
/// cleaning up partial scratch directories on failure.
///
/// Consecutive catch-up failures back off exponentially up to
/// [`FollowerPolicy::max_backoff`] and trip a circuit breaker after
/// [`FollowerPolicy::max_consecutive_failures`], surfacing stalled status via
/// [`ReplicaFollower::status`].
pub struct ReplicaFollower {
    stop: Arc<std::sync::atomic::AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
    applied: Arc<std::sync::atomic::AtomicU64>,
    status: Arc<Mutex<FollowerStatus>>,
    current: Arc<Mutex<Arc<Database>>>,
}

/// Told about every database a follower catches up to.
///
/// A follower replaces the store behind the handle it holds when a fallback
/// rebuild occurs, and a server hands that database out from a registry of its
/// own. Without a publisher the registry would keep answering from the old
/// database after a rebuild.
pub type Publish = Arc<dyn Fn(Arc<Database>) + Send + Sync>;

impl ReplicaFollower {
    /// Follow `archive` into `database`, applying WAL incrementally and falling
    /// back to a bounded rebuild in `scratch` only when WAL retention is
    /// exceeded.
    pub fn start(
        database: Arc<Database>,
        base: PathBuf,
        archive: PathBuf,
        scratch: PathBuf,
        config: spyd_core::config::SpydConfig,
        interval: Duration,
    ) -> SpydResult<ReplicaFollower> {
        Self::start_with_policy(
            database,
            base,
            archive,
            scratch,
            config,
            interval,
            None,
            FollowerPolicy::default(),
        )
    }

    /// The same, publishing any rebuilt database to `publish`.
    #[allow(clippy::too_many_arguments)]
    pub fn start_with_publisher(
        database: Arc<Database>,
        base: PathBuf,
        archive: PathBuf,
        scratch: PathBuf,
        config: spyd_core::config::SpydConfig,
        interval: Duration,
        publish: Option<Publish>,
    ) -> SpydResult<ReplicaFollower> {
        Self::start_with_policy(
            database,
            base,
            archive,
            scratch,
            config,
            interval,
            publish,
            FollowerPolicy::default(),
        )
    }

    /// The same, with an explicit [`FollowerPolicy`] controlling backoff,
    /// circuit breaking, and scratch disk budget.
    #[allow(clippy::too_many_arguments)]
    pub fn start_with_policy(
        database: Arc<Database>,
        base: PathBuf,
        archive: PathBuf,
        scratch: PathBuf,
        config: spyd_core::config::SpydConfig,
        interval: Duration,
        publish: Option<Publish>,
        policy: FollowerPolicy,
    ) -> SpydResult<ReplicaFollower> {
        if interval.is_zero() {
            return Err(SpydError::InvalidArgument(
                "the follow interval must be positive".to_owned(),
            ));
        }
        let initial_lsn = database
            .replica_applied_lsn()
            .unwrap_or_else(|| database.last_lsn());
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let applied = Arc::new(std::sync::atomic::AtomicU64::new(initial_lsn));
        let status = Arc::new(Mutex::new(FollowerStatus {
            applied_lsn: initial_lsn,
            target_lsn: initial_lsn,
            consecutive_failures: 0,
            stalled: false,
            last_error: None,
            incremental_applies: 0,
            incremental_records_applied: 0,
            full_rebuilds: 0,
        }));
        let current = Arc::new(Mutex::new(Arc::clone(&database)));
        let thread_stop = Arc::clone(&stop);
        let thread_applied = Arc::clone(&applied);
        let thread_status = Arc::clone(&status);
        let thread_current = Arc::clone(&current);
        let thread_publish = publish;
        let max_backoff = policy.max_backoff.max(interval);
        let thread = std::thread::Builder::new()
            .name("spyddb-replica-follower".to_owned())
            .spawn(move || {
                let base_directory = thread_current
                    .lock()
                    .data_directory()
                    .to_path_buf();
                let mut from = initial_lsn;
                let mut consecutive_failures = 0u32;
                let mut next_wait = interval;
                while !thread_stop.load(std::sync::atomic::Ordering::Acquire) {
                    std::thread::park_timeout(next_wait);
                    if thread_stop.load(std::sync::atomic::Ordering::Acquire) {
                        break;
                    }
                    let target = match replication_status(&archive) {
                        Ok(st) => st.archived_lsn,
                        // Nothing shipped yet, which is the ordinary case.
                        Err(_) => {
                            next_wait = interval;
                            continue;
                        }
                    };
                    {
                        let mut st = thread_status.lock();
                        if target > st.target_lsn {
                            st.target_lsn = target;
                        }
                    }
                    if target <= from {
                        next_wait = interval;
                        continue;
                    }

                    let current_db = Arc::clone(&thread_current.lock());
                    let wal_dir = archive.join("wal");
                    let step_result = match current_db.apply_wal_archive(
                        &wal_dir,
                        from,
                        target,
                        &config,
                    ) {
                        Ok(spyd_storage::WalReplayOutcome::Applied {
                            records_applied, ..
                        }) => {
                            from = target;
                            thread_applied.store(target, std::sync::atomic::Ordering::Release);
                            let mut st = thread_status.lock();
                            st.applied_lsn = target;
                            st.consecutive_failures = 0;
                            st.stalled = false;
                            st.last_error = None;
                            st.incremental_applies = st.incremental_applies.saturating_add(1);
                            st.incremental_records_applied = st
                                .incremental_records_applied
                                .saturating_add(records_applied);
                            Ok(())
                        }
                        Ok(spyd_storage::WalReplayOutcome::GapExceeded {
                            expected_lsn,
                            earliest_available_lsn,
                        }) => {
                            log::warn!(
                                "replica WAL gap exceeded retention (expected LSN {expected_lsn}, \
                                 archive starts at {earliest_available_lsn:?}); falling back to \
                                 bounded full rebuild at LSN {target}"
                            );
                            run_fallback_rebuild(
                                &base,
                                &archive,
                                &scratch,
                                target,
                                &config,
                                policy.max_scratch_bytes,
                                &base_directory,
                                &thread_current,
                                &thread_applied,
                                &thread_status,
                                &thread_publish,
                            )
                            .map(|()| {
                                from = target;
                            })
                        }
                        Err(SpydError::Storage(
                            spyd_core::error::StorageError::StoreIsReadOnly,
                        )) => run_fallback_rebuild(
                            &base,
                            &archive,
                            &scratch,
                            target,
                            &config,
                            policy.max_scratch_bytes,
                            &base_directory,
                            &thread_current,
                            &thread_applied,
                            &thread_status,
                            &thread_publish,
                        )
                        .map(|()| {
                            from = target;
                        }),
                        Err(error) => Err(error),
                    };

                    match step_result {
                        Ok(()) => {
                            consecutive_failures = 0;
                            next_wait = interval;
                        }
                        Err(error) => {
                            consecutive_failures = consecutive_failures.saturating_add(1);
                            let tripped = policy.max_consecutive_failures > 0
                                && consecutive_failures >= policy.max_consecutive_failures;
                            {
                                let mut st = thread_status.lock();
                                st.consecutive_failures = consecutive_failures;
                                st.stalled = tripped;
                                st.last_error = Some(error.to_string());
                            }
                            if tripped {
                                log::error!(
                                    "the replica follower stalled after {consecutive_failures} \
                                     consecutive failures reaching LSN {target}: {error}"
                                );
                                while !thread_stop.load(std::sync::atomic::Ordering::Acquire) {
                                    std::thread::park();
                                }
                                break;
                            }
                            let shift = consecutive_failures.saturating_sub(1).min(20);
                            let multiplier = 1u32 << shift;
                            next_wait = interval.saturating_mul(multiplier).min(max_backoff);
                            log::error!(
                                "the replica cannot catch up to {target} (attempt \
                                 {consecutive_failures}, retrying in {:?}): {error}",
                                next_wait
                            );
                        }
                    }
                }
            })
            .map_err(|error| {
                SpydError::Internal(format!("the replica follower cannot start: {error}"))
            })?;
        Ok(ReplicaFollower {
            stop,
            thread: Some(thread),
            applied,
            status,
            current,
        })
    }

    /// The last sequence this replica has caught up to.
    pub fn applied_lsn(&self) -> u64 {
        self.applied.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Snapshot of the follower's progress, failure count, and circuit-breaker
    /// state.
    pub fn status(&self) -> FollowerStatus {
        self.status.lock().clone()
    }

    /// Read-only monitor handle for scraping follower status from metrics or
    /// health endpoints.
    pub fn monitor(&self) -> FollowerMonitor {
        FollowerMonitor {
            status: Arc::clone(&self.status),
        }
    }

    /// True when the follower's circuit breaker has tripped after repeated
    /// catch-up failures.
    pub fn is_stalled(&self) -> bool {
        self.status.lock().stalled
    }

    /// The replica as it is now. Under normal incremental catch-up this is the
    /// same live database handle; on a fallback rebuild it is swapped
    /// atomically so callers see either the complete old store or the complete
    /// new store.
    pub fn database(&self) -> Arc<Database> {
        Arc::clone(&self.current.lock())
    }

    /// Stop following. The database stays at the sequence it reached.
    pub fn shutdown(mut self) {
        self.stop
            .store(true, std::sync::atomic::Ordering::Release);
        if let Some(thread) = self.thread.take() {
            thread.thread().unpark();
            let _ = thread.join();
        }
    }
}

impl Drop for ReplicaFollower {
    fn drop(&mut self) {
        self.stop
            .store(true, std::sync::atomic::Ordering::Release);
        if let Some(thread) = self.thread.take() {
            thread.thread().unpark();
            let _ = thread.join();
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn run_fallback_rebuild(
    base: &Path,
    archive: &Path,
    scratch: &Path,
    target: u64,
    config: &spyd_core::config::SpydConfig,
    max_scratch_bytes: u64,
    base_directory: &Path,
    current: &Arc<Mutex<Arc<Database>>>,
    applied: &Arc<std::sync::atomic::AtomicU64>,
    status: &Arc<Mutex<FollowerStatus>>,
    publish: &Option<Publish>,
) -> SpydResult<()> {
    let fresh = rebuild_at(base, archive, scratch, target, config, max_scratch_bytes)?;
    let previous = std::mem::replace(&mut *current.lock(), Arc::new(fresh));
    applied.store(target, std::sync::atomic::Ordering::Release);
    {
        let mut st = status.lock();
        st.applied_lsn = target;
        st.consecutive_failures = 0;
        st.stalled = false;
        st.last_error = None;
        st.full_rebuilds = st.full_rebuilds.saturating_add(1);
    }
    if let Some(publish) = publish {
        publish(Arc::clone(&current.lock()));
    }
    let stale = previous.data_directory().to_path_buf();
    drop(previous);
    if stale != base_directory {
        let _ = std::fs::remove_dir_all(&stale);
    }
    Ok(())
}

/// Estimate the disk bytes required for a restore of `base` + `wal_dir`
/// including replay/checkpoint headroom.
fn required_rebuild_bytes(base: &Path, wal_dir: &Path) -> SpydResult<u64> {
    let base_bytes = directory_size_bytes(base, true)?;
    let wal_bytes = if wal_dir.exists() {
        directory_size_bytes(wal_dir, false)?
    } else {
        0
    };
    let raw = base_bytes.saturating_add(wal_bytes);
    // Reserve 10% headroom for checkpoint/meta pages during replay.
    let headroom = raw / 10;
    Ok(raw.saturating_add(headroom))
}

fn directory_size_bytes(path: &Path, skip_restore_ignored: bool) -> SpydResult<u64> {
    let mut total = 0u64;
    for entry in std::fs::read_dir(path).map_err(|error| {
        SpydError::Internal(format!(
            "cannot measure directory {}: {error}",
            path.display()
        ))
    })? {
        let entry = entry.map_err(|error| {
            SpydError::Internal(format!(
                "cannot read directory entry in {}: {error}",
                path.display()
            ))
        })?;
        if skip_restore_ignored {
            let name = entry.file_name();
            if name == "LOCK" || name == "wal" {
                continue;
            }
        }
        let kind = entry.file_type().map_err(|error| {
            SpydError::Internal(format!(
                "cannot inspect {}: {error}",
                entry.path().display()
            ))
        })?;
        if kind.is_dir() {
            total = total.saturating_add(directory_size_bytes(&entry.path(), false)?);
        } else if kind.is_file() {
            let len = entry
                .metadata()
                .map_err(|error| {
                    SpydError::Internal(format!(
                        "cannot stat {}: {error}",
                        entry.path().display()
                    ))
                })?
                .len();
            total = total.saturating_add(len);
        }
    }
    Ok(total)
}

/// A database rebuilt from the shipped base and WAL at `target`, refusing
/// before copying if the scratch budget or filesystem free space is
/// insufficient, and cleaning up partial output on failure.
fn rebuild_at(
    base: &Path,
    archive: &Path,
    scratch: &Path,
    target: u64,
    config: &spyd_core::config::SpydConfig,
    max_scratch_bytes: u64,
) -> SpydResult<Database> {
    spyd_storage::security::create_private_directory(scratch)?;
    let wal_dir = archive.join("wal");
    let required = required_rebuild_bytes(base, &wal_dir)?;
    if max_scratch_bytes > 0 && required > max_scratch_bytes {
        return Err(SpydError::Internal(format!(
            "replica scratch rebuild needs {required} bytes, exceeding the configured scratch \
             budget of {max_scratch_bytes} bytes"
        )));
    }
    if let Some(available) = spyd_storage::available_filesystem_bytes(scratch)? {
        let needed = required.saturating_add(config.storage.reserve_bytes);
        if available < needed {
            return Err(SpydError::Internal(format!(
                "replica scratch volume has {available} free bytes, below the {needed} bytes \
                 required for rebuild and reserve"
            )));
        }
    }
    // Each catch-up gets its own destination so a partially rebuilt directory
    // can never be mistaken for a complete one.
    let destination = scratch.join(format!("catchup-{target}"));
    if destination.exists() {
        std::fs::remove_dir_all(&destination).map_err(|error| {
            SpydError::Internal(format!("the catch-up directory cannot be cleared: {error}"))
        })?;
    }
    let mut config = config.clone();
    config.storage.data_dir = destination.clone();
    match Database::restore_to_lsn(base, &wal_dir, &destination, target, &config) {
        Ok(database) => Ok(database),
        Err(error) => {
            // Remove any partially copied files so repeated failures cannot
            // fill the volume.
            let _ = std::fs::remove_dir_all(&destination);
            Err(error)
        }
    }
}

/// Storage key under namespace `0x04` holding durable replica fencing & lease state.
pub const FENCING_STATE_KEY: &[u8] = &[0x04, 0x05];
const FENCING_MAGIC: &[u8; 8] = b"SPYDFNC1";
const FENCING_VERSION: u32 = 1;

fn fencing_now_us() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_micros() as i64)
}

/// Current replication role persisted on this node.
#[derive(Debug, Clone, Copy, serde::Serialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum ReplicaRole {
    #[default]
    Primary,
    Standby,
    Fenced,
}

impl<'de> serde::Deserialize<'de> for ReplicaRole {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        match s.as_str() {
            "primary" => Ok(Self::Primary),
            "standby" => Ok(Self::Standby),
            "fenced" => Ok(Self::Fenced),
            other => Err(serde::de::Error::unknown_variant(
                other,
                &["primary", "standby", "fenced"],
            )),
        }
    }
}

/// Durable epoch-fenced replication state and primary lease metadata.
#[derive(Debug, Clone, serde::Serialize, Deserialize, PartialEq, Eq)]
pub struct FencingState {
    pub role: ReplicaRole,
    pub fencing_epoch: u64,
    pub primary_node_id: String,
    pub lease_until_us: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fenced_by: Option<String>,
    #[serde(default)]
    pub updated_us: i64,
}

impl Default for FencingState {
    fn default() -> Self {
        Self {
            role: ReplicaRole::Primary,
            fencing_epoch: 1,
            primary_node_id: "local".to_owned(),
            lease_until_us: 0,
            fenced_by: None,
            updated_us: 0,
        }
    }
}

/// Read and verify the CRC32C-protected fencing state from `engine`.
pub fn load_fencing_state(engine: &spyd_storage::StorageEngine) -> SpydResult<FencingState> {
    let Some(raw) = engine.get(FENCING_STATE_KEY)? else {
        return Ok(FencingState::default());
    };
    if raw.len() < 16 || &raw[..8] != FENCING_MAGIC {
        return Err(SpydError::Corruption(
            "fencing state header invalid or corrupted".to_owned(),
        ));
    }
    let ver = u32::from_le_bytes(raw[8..12].try_into().expect("four bytes"));
    if ver != FENCING_VERSION {
        return Err(SpydError::Corruption(format!(
            "unsupported fencing state version {ver}"
        )));
    }
    let expected_crc = u32::from_le_bytes(raw[12..16].try_into().expect("four bytes"));
    let payload = &raw[16..];
    let actual_crc = crc32c::crc32c(payload);
    if actual_crc != expected_crc {
        return Err(SpydError::Corruption(
            "fencing state CRC mismatch".to_owned(),
        ));
    }
    serde_json::from_slice(payload)
        .map_err(|e| SpydError::Corruption(format!("corrupt fencing state JSON: {e}")))
}

/// Persist the CRC32C-protected fencing state atomically via WAL.
pub fn save_fencing_state(
    engine: &spyd_storage::StorageEngine,
    state: &FencingState,
) -> SpydResult<()> {
    let payload = serde_json::to_vec(state)
        .map_err(|e| SpydError::Internal(format!("serialize fencing state: {e}")))?;
    let crc = crc32c::crc32c(&payload);
    let mut buf = Vec::with_capacity(16 + payload.len());
    buf.extend_from_slice(FENCING_MAGIC);
    buf.extend_from_slice(&FENCING_VERSION.to_le_bytes());
    buf.extend_from_slice(&crc.to_le_bytes());
    buf.extend_from_slice(&payload);
    engine.put(FENCING_STATE_KEY, &buf)
}

/// Fence the local node at `new_epoch`, refusing epoch downgrades.
pub fn fence_local_node(
    engine: &spyd_storage::StorageEngine,
    new_epoch: u64,
    fenced_by: &str,
) -> SpydResult<FencingState> {
    let cur = load_fencing_state(engine)?;
    if new_epoch < cur.fencing_epoch {
        return Err(SpydError::InvalidArgument(format!(
            "stale_epoch: incoming fencing epoch {new_epoch} is below current {}",
            cur.fencing_epoch
        )));
    }
    let next = FencingState {
        role: ReplicaRole::Fenced,
        fencing_epoch: new_epoch,
        primary_node_id: cur.primary_node_id,
        lease_until_us: 0,
        fenced_by: Some(fenced_by.to_owned()),
        updated_us: fencing_now_us(),
    };
    save_fencing_state(engine, &next)?;
    Ok(next)
}

/// Renew the active primary's lease TTL (in milliseconds). Refused when fenced.
pub fn renew_primary_lease(
    engine: &spyd_storage::StorageEngine,
    node_id: &str,
    lease_ttl_ms: u64,
) -> SpydResult<FencingState> {
    let cur = load_fencing_state(engine)?;
    if cur.role == ReplicaRole::Fenced {
        return Err(SpydError::Replication {
            message: "primary_fenced: fenced node cannot renew primary lease".to_owned(),
            outcome_unknown: false,
        });
    }
    let now = fencing_now_us();
    let ttl_us = i64::try_from(lease_ttl_ms.saturating_mul(1_000)).unwrap_or(i64::MAX / 2);
    let next = FencingState {
        role: ReplicaRole::Primary,
        fencing_epoch: cur.fencing_epoch.max(1),
        primary_node_id: node_id.to_owned(),
        lease_until_us: now.saturating_add(ttl_us),
        fenced_by: None,
        updated_us: now,
    };
    save_fencing_state(engine, &next)?;
    Ok(next)
}

/// Promote a standby replica to primary with automatic split-brain fencing.
///
/// Actively invokes `fence_old_primary(new_epoch)` first. If active fencing fails
/// (e.g. network partition / dead host), promotion is REFUSED (`split_brain_risk`)
/// unless the old primary's lease has strictly expired (`now_us > lease_until_us`).
pub fn promote_replica_fenced<F>(
    engine: &spyd_storage::StorageEngine,
    new_primary_id: &str,
    lease_ttl_ms: u64,
    observed_primary_epoch: u64,
    observed_primary_lease_until_us: Option<i64>,
    fence_old_primary: F,
) -> SpydResult<FencingState>
where
    F: FnOnce(u64) -> SpydResult<()>,
{
    let cur = load_fencing_state(engine)?;
    let new_epoch = cur
        .fencing_epoch
        .max(observed_primary_epoch)
        .saturating_add(1)
        .max(1);
    let active_fenced = fence_old_primary(new_epoch).is_ok();
    let now = fencing_now_us();
    let lease_until = observed_primary_lease_until_us.unwrap_or(cur.lease_until_us);
    if !active_fenced && lease_until > now {
        return Err(SpydError::Replication {
            message: format!(
                "split_brain_risk: old primary could not be fenced and its lease remains valid for {} ms",
                (lease_until - now) / 1_000
            ),
            outcome_unknown: false,
        });
    }
    let ttl_us = i64::try_from(lease_ttl_ms.saturating_mul(1_000)).unwrap_or(i64::MAX / 2);
    let next = FencingState {
        role: ReplicaRole::Primary,
        fencing_epoch: new_epoch,
        primary_node_id: new_primary_id.to_owned(),
        lease_until_us: now.saturating_add(ttl_us),
        fenced_by: None,
        updated_us: now,
    };
    save_fencing_state(engine, &next)?;
    Ok(next)
}

/// Network transport abstraction pulling serialized WAL batches from a remote primary.
pub trait WalStreamSource: Send + Sync {
    fn fetch_batch(
        &self,
        from_lsn_exclusive: u64,
        max_frames: usize,
        max_bytes: usize,
    ) -> SpydResult<spyd_storage::WalStreamBatch>;
}

/// Progress and health snapshot for [`StreamingReplicaFollower`].
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct StreamingFollowerStatus {
    pub primary_url: String,
    pub applied_lsn: u64,
    pub primary_head_lsn: u64,
    pub lag_lsn: u64,
    pub batches_applied: u64,
    pub frames_applied: u64,
    pub consecutive_failures: u32,
    pub stalled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

/// Continuous network WAL follower pulling live frames over a [`WalStreamSource`]
/// without shared filesystems.
pub struct StreamingReplicaFollower {
    stop: Arc<std::sync::atomic::AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
    applied: Arc<std::sync::atomic::AtomicU64>,
    status: Arc<Mutex<StreamingFollowerStatus>>,
}

impl StreamingReplicaFollower {
    /// Start background WAL streaming from `source` into `database`.
    pub fn start(
        database: Arc<Database>,
        primary_url: String,
        source: Arc<dyn WalStreamSource>,
        interval: Duration,
        policy: FollowerPolicy,
    ) -> SpydResult<Self> {
        if interval.is_zero() {
            return Err(SpydError::InvalidArgument(
                "the streaming follow interval must be positive".to_owned(),
            ));
        }
        let initial_lsn = database.replica_applied_lsn().unwrap_or(0);
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let applied = Arc::new(std::sync::atomic::AtomicU64::new(initial_lsn));
        let status = Arc::new(Mutex::new(StreamingFollowerStatus {
            primary_url,
            applied_lsn: initial_lsn,
            primary_head_lsn: initial_lsn,
            lag_lsn: 0,
            batches_applied: 0,
            frames_applied: 0,
            consecutive_failures: 0,
            stalled: false,
            last_error: None,
        }));
        let t_stop = Arc::clone(&stop);
        let t_applied = Arc::clone(&applied);
        let t_status = Arc::clone(&status);
        let max_backoff = policy.max_backoff.max(interval);
        let thread = std::thread::Builder::new()
            .name("spyddb-wal-stream-follower".to_owned())
            .spawn(move || {
                let mut from = initial_lsn;
                let mut consecutive_failures = 0u32;
                let mut next_wait = Duration::from_millis(1);
                while !t_stop.load(std::sync::atomic::Ordering::Acquire) {
                    std::thread::park_timeout(next_wait);
                    if t_stop.load(std::sync::atomic::Ordering::Acquire) {
                        break;
                    }
                    let step = source.fetch_batch(from, 512, 4 * 1024 * 1024).and_then(|batch| {
                        if batch.gap_exceeded {
                            return Err(SpydError::Internal(format!(
                                "streaming WAL gap exceeded after LSN {from} (primary earliest {})",
                                batch.first_lsn
                            )));
                        }
                        if batch.frames.is_empty() {
                            return Ok((from, batch.primary_head_lsn, 0u64));
                        }
                        match database.apply_wal_frames(from, &batch.frames)? {
                            spyd_storage::WalReplayOutcome::Applied {
                                records_applied,
                                last_lsn,
                            } => Ok((last_lsn, batch.primary_head_lsn.max(last_lsn), records_applied)),
                            spyd_storage::WalReplayOutcome::GapExceeded {
                                expected_lsn,
                                ..
                            } => Err(SpydError::Internal(format!(
                                "streaming WAL gap exceeded at LSN {expected_lsn}"
                            ))),
                        }
                    });
                    match step {
                        Ok((new_lsn, head_lsn, count)) => {
                            consecutive_failures = 0;
                            if count > 0 {
                                from = new_lsn;
                                t_applied.store(new_lsn, std::sync::atomic::Ordering::Release);
                                next_wait = Duration::from_millis(5);
                            } else {
                                next_wait = interval;
                            }
                            let mut st = t_status.lock();
                            st.applied_lsn = from;
                            st.primary_head_lsn = st.primary_head_lsn.max(head_lsn).max(from);
                            st.lag_lsn = st.primary_head_lsn.saturating_sub(from);
                            st.consecutive_failures = 0;
                            st.stalled = false;
                            st.last_error = None;
                            if count > 0 {
                                st.batches_applied = st.batches_applied.saturating_add(1);
                                st.frames_applied = st.frames_applied.saturating_add(count);
                            }
                        }
                        Err(err) => {
                            consecutive_failures = consecutive_failures.saturating_add(1);
                            let tripped = policy.max_consecutive_failures > 0
                                && consecutive_failures >= policy.max_consecutive_failures;
                            {
                                let mut st = t_status.lock();
                                st.consecutive_failures = consecutive_failures;
                                st.stalled = tripped;
                                st.last_error = Some(err.to_string());
                            }
                            if tripped {
                                while !t_stop.load(std::sync::atomic::Ordering::Acquire) {
                                    std::thread::park();
                                }
                                break;
                            }
                            let shift = consecutive_failures.saturating_sub(1).min(20);
                            next_wait = interval.saturating_mul(1u32 << shift).min(max_backoff);
                        }
                    }
                }
            })
            .map_err(|e| SpydError::Internal(format!("wal stream follower failed to start: {e}")))?;
        Ok(Self {
            stop,
            thread: Some(thread),
            applied,
            status,
        })
    }

    /// Last primary LSN applied by this streaming follower.
    pub fn applied_lsn(&self) -> u64 {
        self.applied.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Snapshot of current streaming progress and lag.
    pub fn status(&self) -> StreamingFollowerStatus {
        self.status.lock().clone()
    }

    /// Stop the streaming follower thread cleanly.
    pub fn shutdown(&mut self) {
        self.stop.store(true, std::sync::atomic::Ordering::Release);
        if let Some(t) = self.thread.take() {
            t.thread().unpark();
            let _ = t.join();
        }
    }
}

impl Drop for StreamingReplicaFollower {
    fn drop(&mut self) {
        self.shutdown();
    }
}
