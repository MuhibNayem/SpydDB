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
use sonic_core::{SonicError, SonicResult};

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
    pub fn status(&self) -> SonicResult<ReplicationStatus> {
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
) -> SonicResult<ReplicationSpine> {
    if interval.is_zero() {
        return Err(SonicError::InvalidArgument(
            "the replication interval must be positive".to_owned(),
        ));
    }
    if destination.starts_with(database.data_directory())
        || database.data_directory().starts_with(&destination)
    {
        return Err(SonicError::InvalidArgument(
            "the replication destination cannot contain or be inside the store".to_owned(),
        ));
    }
    let base = destination.join("base");
    let archive = destination.join("wal");
    sonic_storage::security::create_private_directory(&destination)?;
    if !base.join("backup.json").is_file() {
        if base.exists()
            && std::fs::read_dir(&base)
                .map_err(|error| SonicError::Internal(error.to_string()))?
                .next()
                .is_some()
        {
            return Err(SonicError::Internal(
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
pub fn replication_status(destination: &Path) -> SonicResult<ReplicationStatus> {
    let base: BaseManifest = serde_json::from_slice(
        &std::fs::read(destination.join("base").join("backup.json")).map_err(|error| {
            SonicError::Internal(format!(
                "the replication base manifest cannot be read: {error}"
            ))
        })?,
    )
    .map_err(|error| SonicError::Internal(format!("the base manifest is damaged: {error}")))?;
    let archived_lsn = match std::fs::read(destination.join("wal").join("wal.json")) {
        Ok(bytes) => {
            let archive: ArchiveManifest = serde_json::from_slice(&bytes).map_err(|error| {
                SonicError::Internal(format!("the archive manifest is damaged: {error}"))
            })?;
            archive.last_lsn
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => base.lsn,
        Err(error) => {
            return Err(SonicError::Internal(format!(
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
    config: &sonic_core::config::SonicConfig,
) -> SonicResult<Database> {
    let status = replication_status(destination)?;
    if target_lsn < status.base_lsn {
        return Err(SonicError::InvalidArgument(format!(
            "the promotion target {target_lsn} is before the base LSN {}",
            status.base_lsn
        )));
    }
    if target_lsn > status.archived_lsn {
        return Err(SonicError::InvalidArgument(format!(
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

/// A replica that keeps up with the primary as it writes.
///
/// A promoted snapshot answers with the rows that had shipped when it was
/// promoted and never changes after that. This is what keeps it current: it
/// watches the archive the primary ships to, and when the archive reaches a
/// later LSN it rebuilds the store from the base and the WAL through the
/// engine's own point-in-time recovery, then publishes the new database.
///
/// # Why recovery rather than applying records
///
/// A WAL record is a physical write to a version chain. Applying one below the
/// engine puts the bytes in the store without rebuilding the version head a
/// query reads through, so a row is *stored* and *invisible* — which is what an
/// earlier attempt at this did, and it is indistinguishable from data loss.
/// [`Database::restore_to_lsn`] is the path that reconstitutes visibility
/// because it opens the store at a sequence, and the engine's recovery builds
/// the heads. It is more expensive than an incremental apply, and it is the
/// only version that answers correctly.
///
/// # Why the database is swapped rather than updated
///
/// `Engine::open_until` takes ownership of a directory. Making a running store
/// see a new sequence in place is a different feature with different failure
/// modes; rebuilding beside it and swapping the handle is the shape the shipped
/// code already proves.
pub struct ReplicaFollower {
    stop: Arc<std::sync::atomic::AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
    applied: Arc<std::sync::atomic::AtomicU64>,
    current: Arc<Mutex<Arc<Database>>>,
}

/// Told about every database a follower catches up to.
///
/// A follower replaces the store behind the handle it holds, but a server hands
/// that database out from a registry of its own. Without a publisher the
/// registry keeps answering from the database the server opened, so the replica
/// routes reads to a store that never advances — a follower that only its own
/// handle can see is not following anything a client would notice.
pub type Publish = Arc<dyn Fn(Arc<Database>) + Send + Sync>;

impl ReplicaFollower {
    /// Follow `archive` into `database`, replacing its handle as it catches up.
    ///
    /// `base` is the base backup the primary shipped, `archive` the directory
    /// holding the WAL archive, and `scratch` a directory the follower rebuilds
    /// in — it must be on the same filesystem as the final location and outside
    /// both. `interval` bounds how stale the replica may be.
    pub fn start(
        database: Arc<Database>,
        base: PathBuf,
        archive: PathBuf,
        scratch: PathBuf,
        config: sonic_core::config::SonicConfig,
        interval: Duration,
    ) -> SonicResult<ReplicaFollower> {
        Self::start_with_publisher(database, base, archive, scratch, config, interval, None)
    }

    /// The same, publishing every catch-up to `publish`.
    #[allow(clippy::too_many_arguments)]
    pub fn start_with_publisher(
        database: Arc<Database>,
        base: PathBuf,
        archive: PathBuf,
        scratch: PathBuf,
        config: sonic_core::config::SonicConfig,
        interval: Duration,
        publish: Option<Publish>,
    ) -> SonicResult<ReplicaFollower> {
        if interval.is_zero() {
            return Err(SonicError::InvalidArgument(
                "the follow interval must be positive".to_owned(),
            ));
        }
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let applied = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let current = Arc::new(Mutex::new(Arc::clone(&database)));
        let thread_stop = Arc::clone(&stop);
        let thread_applied = Arc::clone(&applied);
        let thread_current = Arc::clone(&current);
        let thread_publish = publish;
        let thread = std::thread::Builder::new()
            .name("sonicdb-replica-follower".to_owned())
            .spawn(move || {
                // Start from whatever the replica was built at.
                let base_directory = thread_current
                    .lock()
                    .data_directory()
                    .to_path_buf();
                let mut from = thread_current.lock().commit_sequence();
                while !thread_stop.load(std::sync::atomic::Ordering::Acquire) {
                    std::thread::park_timeout(interval);
                    if thread_stop.load(std::sync::atomic::Ordering::Acquire) {
                        break;
                    }
                    let target = match replication_status(&archive) {
                        Ok(status) => status.archived_lsn,
                        // Nothing shipped yet, which is the ordinary case.
                        Err(_) => continue,
                    };
                    if target <= from {
                        continue;
                    }
                    // Rebuild at the new sequence, beside the running store so a
                    // failure leaves the replica answering at the old one rather
                    // than not answering at all.
                    match rebuild_at(&base, &archive, &scratch, target, &config) {
                        Ok(fresh) => {
                            let previous = std::mem::replace(
                                &mut *thread_current.lock(),
                                Arc::new(fresh),
                            );
                            from = target;
                            thread_applied.store(target, std::sync::atomic::Ordering::Release);
                            // A server hands its database out from a registry,
                            // so the new one has to reach it or the listener
                            // keeps answering from the store it opened.
                            if let Some(publish) = &thread_publish {
                                publish(Arc::clone(&thread_current.lock()));
                            }
                            // The caught-up directory replaces the old one, so
                            // the old one is removed once nothing else holds
                            // it. Without this every catch-up left a full copy
                            // of the store on disk, which a replica left running
                            // would fill a volume with.
                            let stale = previous.data_directory().to_path_buf();
                            drop(previous);
                            if stale != base_directory {
                                let _ = std::fs::remove_dir_all(&stale);
                            }
                        }
                        Err(error) => {
                            log::error!("the replica cannot catch up to {target}: {error}");
                        }
                    }
                }
            })
            .map_err(|error| {
                SonicError::Internal(format!("the replica follower cannot start: {error}"))
            })?;
        Ok(ReplicaFollower {
            stop,
            thread: Some(thread),
            applied,
            current,
        })
    }

    /// The last sequence this replica has caught up to.
    pub fn applied_lsn(&self) -> u64 {
        self.applied.load(std::sync::atomic::Ordering::Acquire)
    }

    /// The replica as it is now. It is replaced behind this handle as the
    /// follower catches up, so a caller either gets the whole old database or
    /// the whole new one.
    pub fn database(&self) -> Arc<Database> {
        Arc::clone(&self.current.lock())
    }

    /// Stop following. The database stays at the sequence it reached.
    pub fn shutdown(mut self) {
        self.stop
            .store(true, std::sync::atomic::Ordering::Release);
        let _ = self.thread.take().map(|thread| thread.join());
    }
}

impl Drop for ReplicaFollower {
    fn drop(&mut self) {
        self.stop
            .store(true, std::sync::atomic::Ordering::Release);
        let _ = self.thread.take().map(|thread| thread.join());
    }
}

/// A database rebuilt from the shipped base and WAL at `target`.
fn rebuild_at(
    base: &Path,
    archive: &Path,
    scratch: &Path,
    target: u64,
    config: &sonic_core::config::SonicConfig,
) -> SonicResult<Database> {
    // Each catch-up gets its own destination so a partially rebuilt directory
    // can never be mistaken for a complete one.
    let destination = scratch.join(format!("catchup-{target}"));
    if destination.exists() {
        std::fs::remove_dir_all(&destination).map_err(|error| {
            SonicError::Internal(format!("the catch-up directory cannot be cleared: {error}"))
        })?;
    }
    let mut config = config.clone();
    config.storage.data_dir = destination.clone();
    Database::restore_to_lsn(base, &archive.join("wal"), &destination, target, &config)
}
