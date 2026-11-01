//! Persistent multi-version values and snapshot visibility.
//!
//! Data keys keep one value, but that value is a small version list. Each
//! committed write appends a version tagged with a durable commit sequence.
//! A reader carries a snapshot sequence and sees the newest version at or
//! below it. Catalog and sequence keys are deliberately not versioned: they
//! are changed by the catalog and sequence protocols, not by row transactions.
//!
//! A commit holds the commit clock while it reads the current version list,
//! appends its version, and writes the new clock value in the same storage
//! batch. A transaction commit also checks that every key it wrote still has
//! no version newer than its snapshot; that is the write-write conflict test.

use parking_lot::Mutex;

use sonic_core::error::QueryError;
use sonic_core::{SonicError, SonicResult};
use sonic_storage::{BatchOperation, ScanBatch};

use crate::catalog::DATA_NAMESPACE;
use crate::store::Store;

const MAGIC: &[u8; 4] = b"MVCC";
const CLOCK_KEY: &[u8] = &[0x7F, b'C'];
const FLOOR_KEY: &[u8] = &[0x7F, b'F'];
const MAX_VERSIONS: usize = 1_024;

/// The durable allocator for commit sequence numbers.
pub(crate) struct CommitClock {
    next: Mutex<u64>,
    floor: Mutex<u64>,
}

impl CommitClock {
    pub(crate) fn load(base: &dyn Store) -> SonicResult<CommitClock> {
        let next = match base.get(CLOCK_KEY)? {
            Some(bytes) if bytes.len() == 8 => {
                u64::from_le_bytes(bytes.as_slice().try_into().expect("eight bytes"))
            }
            Some(_) => {
                return Err(SonicError::Corruption(
                    "the commit clock is damaged".to_owned(),
                ));
            }
            None => 1,
        };
        let floor = match base.get(FLOOR_KEY)? {
            Some(bytes) if bytes.len() == 8 => {
                u64::from_le_bytes(bytes.as_slice().try_into().expect("eight bytes"))
            }
            Some(_) => {
                return Err(SonicError::Corruption(
                    "the version retention floor is damaged".to_owned(),
                ));
            }
            None => 0,
        };
        Ok(CommitClock {
            next: Mutex::new(next.max(1)),
            floor: Mutex::new(floor),
        })
    }

    pub(crate) fn current(&self) -> u64 {
        self.next.lock().saturating_sub(1)
    }

    pub(crate) fn floor(&self) -> u64 {
        *self.floor.lock()
    }

    pub(crate) fn advance_floor(&self, floor: u64) {
        let mut current = self.floor.lock();
        if floor > *current {
            *current = floor;
        }
    }
}

#[derive(Debug, Clone)]
struct Version {
    sequence: u64,
    time: i64,
    tombstone: bool,
    value: Vec<u8>,
}

/// A read view over the store at one commit sequence.
pub(crate) struct VersionedStore<'a> {
    base: &'a dyn Store,
    clock: &'a CommitClock,
    snapshot: u64,
}

impl<'a> VersionedStore<'a> {
    pub(crate) fn new(base: &'a dyn Store, clock: &'a CommitClock, snapshot: u64) -> Self {
        VersionedStore {
            base,
            clock,
            snapshot,
        }
    }

    pub(crate) fn latest(base: &'a dyn Store, clock: &'a CommitClock) -> Self {
        VersionedStore::new(base, clock, clock.current())
    }

    pub(crate) fn commit(
        &self,
        operations: &[BatchOperation],
        conflict_snapshot: Option<u64>,
    ) -> SonicResult<()> {
        self.commit_with_reads(operations, conflict_snapshot, &[])
    }

    pub(crate) fn commit_with_reads(
        &self,
        operations: &[BatchOperation],
        conflict_snapshot: Option<u64>,
        reads: &[Vec<u8>],
    ) -> SonicResult<()> {
        self.commit_with_extra(operations, conflict_snapshot, reads, |_| Ok(Vec::new()))?;
        Ok(())
    }

    /// Commit the operations and a sequence-addressed set of extra data
    /// entries, in one batch. The extra entries are used for the catalog image:
    /// their keys carry the exact sequence that the whole batch receives, so a
    /// restore can select the image that belongs to its target.
    pub(crate) fn commit_with_extra(
        &self,
        operations: &[BatchOperation],
        conflict_snapshot: Option<u64>,
        reads: &[Vec<u8>],
        extra: impl FnOnce(u64) -> SonicResult<Vec<BatchOperation>>,
    ) -> SonicResult<u64> {
        if let Some(snapshot) = conflict_snapshot {
            for key in reads {
                if !is_data(key) {
                    continue;
                }
                self.check_conflict(key, Some(snapshot))?;
            }
        }
        let mut next = self.clock.next.lock();
        let sequence = *next;
        let commit_time = crate::database::now_micros();
        let mut all = operations.to_vec();
        all.extend(extra(sequence)?);
        let mut batch = Vec::with_capacity(all.len() + 1);
        for operation in &all {
            match operation {
                BatchOperation::Delete { key } if is_data(key) => {
                    self.check_conflict(key, conflict_snapshot)?;
                    let mut versions = self.versions(key)?;
                    versions.push(Version {
                        sequence,
                        time: commit_time,
                        tombstone: true,
                        value: Vec::new(),
                    });
                    batch.push(BatchOperation::Put {
                        key: key.clone(),
                        value: encode(&versions)?,
                    });
                }
                BatchOperation::Put { key, value } if is_data(key) => {
                    self.check_conflict(key, conflict_snapshot)?;
                    let mut versions = self.versions(key)?;
                    versions.push(Version {
                        sequence,
                        time: commit_time,
                        tombstone: false,
                        value: value.clone(),
                    });
                    batch.push(BatchOperation::Put {
                        key: key.clone(),
                        value: encode(&versions)?,
                    });
                }
                operation => batch.push(operation.clone()),
            }
        }
        batch.push(BatchOperation::Put {
            key: CLOCK_KEY.to_vec(),
            value: sequence.saturating_add(1).to_le_bytes().to_vec(),
        });
        self.base.write_batch(&batch)?;
        *next = sequence.saturating_add(1);
        Ok(sequence)
    }

    fn check_conflict(&self, key: &[u8], snapshot: Option<u64>) -> SonicResult<()> {
        let Some(snapshot) = snapshot else {
            return Ok(());
        };
        let Some(raw) = self.base.get(key)? else {
            return Ok(());
        };
        let latest = versions(&raw).iter().map(|version| version.sequence).max();
        if latest.is_some_and(|latest| latest > snapshot) {
            return Err(QueryError::SerializationConflict(format!(
                "the transaction touched a key that was committed after its snapshot \
                 ({latest:?} > {snapshot})"
            ))
            .into());
        }
        Ok(())
    }

    fn versions(&self, key: &[u8]) -> SonicResult<Vec<Version>> {
        Ok(match self.base.get(key)? {
            Some(raw) => versions(&raw),
            None => Vec::new(),
        })
    }

    fn raw_visible(&self, raw: &[u8]) -> Option<Vec<u8>> {
        if !raw.starts_with(MAGIC) {
            // A value written before versioning is visible everywhere.
            return Some(raw.to_vec());
        }
        visible(raw, self.snapshot)
    }
}

impl Store for VersionedStore<'_> {
    fn get(&self, key: &[u8]) -> SonicResult<Option<Vec<u8>>> {
        let Some(raw) = self.base.get(key)? else {
            return Ok(None);
        };
        if is_data(key) {
            Ok(self.raw_visible(&raw))
        } else {
            Ok(Some(raw))
        }
    }

    fn scan_batch(&self, start: &[u8], end: Option<&[u8]>, limit: usize) -> SonicResult<ScanBatch> {
        let batch = self.base.scan_batch(start, end, limit)?;
        let entries = batch
            .entries
            .into_iter()
            .filter_map(|(key, raw)| {
                if is_data(&key) {
                    self.raw_visible(&raw).map(|raw| (key, raw))
                } else {
                    Some((key, raw))
                }
            })
            .collect();
        Ok(ScanBatch {
            entries,
            resume: batch.resume,
        })
    }

    fn write_batch(&self, operations: &[BatchOperation]) -> SonicResult<()> {
        self.commit(operations, None)
    }
}

fn is_data(key: &[u8]) -> bool {
    key.first() == Some(&DATA_NAMESPACE)
}

fn versions(raw: &[u8]) -> Vec<Version> {
    if !raw.starts_with(MAGIC) {
        return vec![Version {
            sequence: 0,
            time: 0,
            tombstone: false,
            value: raw.to_vec(),
        }];
    }
    let mut input = &raw[MAGIC.len()..];
    let Some(count) = read_u32(&mut input) else {
        return Vec::new();
    };
    let mut versions = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let Some(sequence) = read_u64(&mut input) else {
            return Vec::new();
        };
        let Some(time) = read_i64(&mut input) else {
            return Vec::new();
        };
        let Some(tombstone) = input.first().copied() else {
            return Vec::new();
        };
        input = &input[1..];
        let Some(length) = read_u32(&mut input) else {
            return Vec::new();
        };
        let length = length as usize;
        if input.len() < length {
            return Vec::new();
        }
        let value = input[..length].to_vec();
        input = &input[length..];
        versions.push(Version {
            sequence,
            time,
            tombstone: tombstone != 0,
            value,
        });
    }
    versions
}

/// Drop versions that no snapshot at or below `horizon` can need, while
/// keeping the newest such version and every newer version.
pub(crate) fn collect(raw: &[u8], horizon: u64) -> SonicResult<Option<Vec<u8>>> {
    if !raw.starts_with(MAGIC) {
        return Ok(None);
    }
    let all = versions(raw);
    if all.is_empty() {
        return Ok(None);
    }
    let newest_old = all
        .iter()
        .filter(|version| version.sequence <= horizon)
        .max_by_key(|version| version.sequence)
        .map(|version| version.sequence);
    let kept: Vec<Version> = all
        .iter()
        .filter(|version| version.sequence >= horizon || Some(version.sequence) == newest_old)
        .cloned()
        .collect();
    if kept.len() == all.len() {
        return Ok(None);
    }
    Ok(Some(encode(&kept)?))
}

/// Number of versions still stored under a raw data value.
#[cfg(test)]
pub(crate) fn version_count(raw: &[u8]) -> usize {
    versions(raw).len()
}

fn visible(raw: &[u8], snapshot: u64) -> Option<Vec<u8>> {
    versions(raw)
        .into_iter()
        .filter(|version| version.sequence <= snapshot)
        .max_by_key(|version| version.sequence)
        .and_then(|version| (!version.tombstone).then_some(version.value))
}

/// The visible value at a commit sequence, for a point-in-time restore.
pub(crate) fn visible_at_sequence(raw: &[u8], sequence: u64) -> Option<Vec<u8>> {
    visible(raw, sequence)
}

/// The visible value at a wall-clock microsecond, for a timestamp restore.
pub(crate) fn visible_at_time(raw: &[u8], timestamp: i64) -> Option<Vec<u8>> {
    if !raw.starts_with(MAGIC) {
        return Some(raw.to_vec());
    }
    versions(raw)
        .into_iter()
        .filter(|version| version.time <= timestamp)
        .max_by_key(|version| version.sequence)
        .and_then(|version| (!version.tombstone).then_some(version.value))
}

/// Highest commit sequence whose commit time is at or below `timestamp`.
pub(crate) fn sequence_at_time(raw: &[u8], timestamp: i64) -> u64 {
    versions(raw)
        .into_iter()
        .filter(|version| version.time <= timestamp)
        .map(|version| version.sequence)
        .max()
        .unwrap_or(0)
}

/// The key that stores the durable commit clock.
pub(crate) fn clock_key() -> Vec<u8> {
    CLOCK_KEY.to_vec()
}

/// The key that stores the earliest sequence a restore may request.
pub(crate) fn floor_key() -> Vec<u8> {
    FLOOR_KEY.to_vec()
}

fn encode(versions: &[Version]) -> SonicResult<Vec<u8>> {
    if versions.len() > MAX_VERSIONS {
        return Err(QueryError::ResourceBudgetExceeded(
            "a key holds more versions than one version chain may keep; the store needs a \
             checkpoint and version collection before another update"
                .to_owned(),
        )
        .into());
    }
    let mut out = Vec::new();
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&(versions.len() as u32).to_le_bytes());
    for version in versions {
        out.extend_from_slice(&version.sequence.to_le_bytes());
        out.extend_from_slice(&version.time.to_le_bytes());
        out.push(u8::from(version.tombstone));
        out.extend_from_slice(&(version.value.len() as u32).to_le_bytes());
        out.extend_from_slice(&version.value);
    }
    if out.len() > sonic_storage::MAX_ENTRY_PAYLOAD {
        return Err(QueryError::ResourceBudgetExceeded(
            "the version chain for one key exceeds the storage limit".to_owned(),
        )
        .into());
    }
    Ok(out)
}

fn read_i64(input: &mut &[u8]) -> Option<i64> {
    let bytes = input.get(..8)?;
    *input = &input[8..];
    Some(i64::from_le_bytes(bytes.try_into().ok()?))
}

fn read_u32(input: &mut &[u8]) -> Option<u32> {
    let bytes = input.get(..4)?;
    *input = &input[4..];
    Some(u32::from_le_bytes(bytes.try_into().ok()?))
}

fn read_u64(input: &mut &[u8]) -> Option<u64> {
    let bytes = input.get(..8)?;
    *input = &input[8..];
    Some(u64::from_le_bytes(bytes.try_into().ok()?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn collection_keeps_the_newest_old_version_and_every_newer_one() {
        let raw = encode(&[
            Version {
                sequence: 1,
                time: 10,
                tombstone: false,
                value: b"one".to_vec(),
            },
            Version {
                sequence: 2,
                time: 20,
                tombstone: false,
                value: b"two".to_vec(),
            },
            Version {
                sequence: 3,
                time: 30,
                tombstone: false,
                value: b"three".to_vec(),
            },
        ])
        .unwrap();
        assert_eq!(visible(&raw, 0), None);
        assert_eq!(visible(&raw, 2), Some(b"two".to_vec()));
        let collected = collect(&raw, 2).unwrap().unwrap();
        assert_eq!(version_count(&collected), 2);
        assert_eq!(visible(&collected, 1), None);
        assert_eq!(visible(&collected, 2), Some(b"two".to_vec()));
        assert_eq!(visible(&collected, 3), Some(b"three".to_vec()));
    }

    #[test]
    fn a_damaged_version_chain_is_not_treated_as_a_row() {
        let mut raw = MAGIC.to_vec();
        raw.extend_from_slice(&100u32.to_le_bytes());
        assert_eq!(version_count(&raw), 0);
        assert_eq!(visible(&raw, u64::MAX), None);
    }
}
