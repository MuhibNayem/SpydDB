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
