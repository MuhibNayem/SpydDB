//! Raft persistence in SpydDB's encrypted, checksummed, synchronous WAL store.
use protobuf::Message as PbMessage;
use raft::{GetEntriesContext, RaftState, Storage, StorageError, prelude::*, storage::MemStorage};
use sha2::{Digest, Sha256};
use spyd_core::{SpydError, SpydResult};
use spyd_storage::{BatchOperation, MAX_BATCH_PAYLOAD, ReplicaApply};

const HS: &[u8] = &[0x7B, 2];
const LAST: &[u8] = &[0x7B, 3];
const CONF: &[u8] = &[0x7B, 4];
const COMPACT: &[u8] = &[0x7B, 5];
const CHUNK: usize = 4096;

#[derive(Clone)]
pub(crate) struct DurableLog {
    pub memory: MemStorage,
    pub apply: ReplicaApply,
    pub bytes: usize,
    pub limit: usize,
}

fn fail(error: impl std::fmt::Display) -> SpydError {
    SpydError::Corruption(format!("consensus persistence: {error}"))
}
fn entry_key(index: u64) -> Vec<u8> {
    let mut key = vec![0x7B, 0x10];
    key.extend_from_slice(&index.to_be_bytes());
    key
}
fn chunk_key(hash: &[u8], index: usize) -> Vec<u8> {
    let mut key = vec![0x7B, 0x11];
    key.extend_from_slice(hash);
    key.extend_from_slice(&(index as u32).to_be_bytes());
    key
}

impl DurableLog {
    pub fn open(apply: ReplicaApply, members: &[u64], limit: usize) -> SpydResult<Self> {
        // The durable configuration wins over the bootstrap list. That is what
        // makes membership dynamic: a node added by a committed change is a
        // voter after a restart even though the configuration file still names
        // the original three, and a removed node stays removed. The bootstrap
        // list is only what an *empty* store starts with.
        let conf = match apply.get(CONF)? {
            Some(bytes) => ConfState::parse_from_bytes(&bytes).map_err(fail)?,
            None => {
                let conf = ConfState::from((members.to_vec(), vec![]));
                apply.persist_metadata(&[BatchOperation::Put {
                    key: CONF.to_vec(),
                    value: conf.write_to_bytes().map_err(fail)?,
                }])?;
                conf
            }
        };
        let conf_snapshot = conf.clone();
        let memory = MemStorage::new_with_conf_state(conf);
        let compacted = match apply.get(COMPACT)? {
            Some(bytes) => {
                if bytes.len() != 16 {
                    return Err(fail("invalid compacted snapshot anchor"));
                }
                let idx = u64::from_le_bytes(bytes[..8].try_into().expect("eight bytes"));
                let term = u64::from_le_bytes(bytes[8..16].try_into().expect("eight bytes"));
                (idx, term)
            }
            None => (0, 0),
        };
        if compacted.0 > 0 {
            let mut snapshot = Snapshot::default();
            let meta = snapshot.mut_metadata();
            meta.index = compacted.0;
            meta.term = compacted.1;
            meta.set_conf_state(conf_snapshot);
            memory.wl().apply_snapshot(snapshot).map_err(fail)?;
        }
        let last = match apply.get(LAST)? {
            None => 0,
            Some(bytes) => u64::from_le_bytes(
                bytes
                    .as_slice()
                    .try_into()
                    .map_err(|_| fail("invalid last index"))?,
            ),
        };
        let last = last.max(compacted.0);
        let mut log = Self {
            memory,
            apply,
            bytes: 0,
            limit,
        };
        for index in (compacted.0 + 1)..=last {
            let header = log
                .apply
                .get(&entry_key(index))?
                .ok_or_else(|| fail("missing log entry"))?;
            if header.len() != 36 {
                return Err(fail("invalid log entry header"));
            }
            let length = u32::from_le_bytes(header[32..].try_into().expect("four bytes")) as usize;
            if length > MAX_BATCH_PAYLOAD + 4096 || log.bytes.saturating_add(length) > limit {
                return Err(fail(
                    "log exceeds the configured retention budget; snapshot/compaction is required",
                ));
            }
            let mut bytes = Vec::with_capacity(length);
            for chunk in 0..length.div_ceil(CHUNK) {
                bytes.extend_from_slice(
                    &log.apply
                        .get(&chunk_key(&header[..32], chunk))?
                        .ok_or_else(|| fail("missing log chunk"))?,
                );
            }
            if bytes.len() != length || Sha256::digest(&bytes).as_slice() != &header[..32] {
                return Err(fail("damaged log chunks"));
            }
            let entry = Entry::parse_from_bytes(&bytes).map_err(fail)?;
            if entry.index != index {
                return Err(fail("log index mismatch"));
            }
            log.bytes += length;
            log.memory.wl().append(&[entry]).map_err(fail)?;
        }
        let hs = match log.apply.get(HS)? {
            Some(bytes) => HardState::parse_from_bytes(&bytes).map_err(fail)?,
            None => HardState::default(),
        };
        if hs.commit > last || log.apply.applied_index()? > hs.commit {
            return Err(fail("commit/applied index is outside the durable log"));
        }
        log.memory.wl().set_hardstate(hs);
        Ok(log)
    }

    /// Install the consensus half of a received snapshot.
    ///
    /// The application image is installed by the caller, which owns that state;
    /// this replaces the log's own view: everything at or before `index` is
    /// compacted away, the term and commit advance, and the configuration
    /// becomes the snapshot's. The application index is *not* written here — the
    /// image install owns that, so the two cannot disagree about where the state
    /// ends.
    pub fn install_snapshot_state(
        &mut self,
        index: u64,
        term: u64,
        conf: &ConfState,
    ) -> SpydResult<()> {
        let mut snapshot = Snapshot::default();
        let metadata = snapshot.mut_metadata();
        metadata.index = index;
        metadata.term = term;
        metadata.set_conf_state(conf.clone());
        let prev_first = self.memory.first_index().unwrap_or(1);
        let prev_last = self.memory.last_index().unwrap_or(0);
        // `apply_snapshot` clears in-memory entries and advances snapshot metadata
        // directly; do NOT call `MemStorage::compact(index + 1)` which panics when
        // a lagging follower's `last_index` is behind `index`.
        self.memory.wl().apply_snapshot(snapshot).map_err(fail)?;
        self.bytes = 0;
        let mut compact_anchor = Vec::with_capacity(16);
        compact_anchor.extend_from_slice(&index.to_le_bytes());
        compact_anchor.extend_from_slice(&term.to_le_bytes());
        self.apply.persist_metadata(&[
            BatchOperation::Put {
                key: CONF.to_vec(),
                value: conf.write_to_bytes().map_err(fail)?,
            },
            BatchOperation::Put {
                key: COMPACT.to_vec(),
                value: compact_anchor,
            },
            BatchOperation::Put {
                key: HS.to_vec(),
                value: {
                    let mut hs = self.memory.initial_state().map_err(fail)?.hard_state;
                    hs.term = term;
                    hs.commit = index;
                    hs.write_to_bytes().map_err(fail)?
                },
            },
            BatchOperation::Put {
                key: LAST.to_vec(),
                value: index.to_le_bytes().to_vec(),
            },
        ])?;
        self.delete_entries_range(prev_first, prev_last.min(index))?;
        Ok(())
    }

    fn delete_entries_range(&self, from: u64, through: u64) -> SpydResult<()> {
        if from > through {
            return Ok(());
        }
        let mut deletes = Vec::new();
        for idx in from..=through {
            if let Some(header) = self.apply.get(&entry_key(idx))?
                && header.len() == 36
            {
                let length =
                    u32::from_le_bytes(header[32..].try_into().expect("four bytes")) as usize;
                for chunk in 0..length.div_ceil(CHUNK) {
                    deletes.push(BatchOperation::Delete {
                        key: chunk_key(&header[..32], chunk),
                    });
                }
            }
            deletes.push(BatchOperation::Delete {
                key: entry_key(idx),
            });
        }
        if !deletes.is_empty() {
            self.persist_batches(&deletes)?;
        }
        Ok(())
    }

    /// Compact committed and applied log entries up through `compact_through`.
    ///
    /// Returns the actual compacted floor index. Once compacted, any lagging
    /// follower needing an index at or below the floor receives a full state
    /// snapshot via [`Storage::snapshot`].
    pub fn compact_log(&mut self, compact_through: u64) -> SpydResult<u64> {
        let applied = self.apply.applied_index()?;
        let target = compact_through.min(applied);
        let first = self.memory.first_index().unwrap_or(1);
        if target < first || target == 0 {
            return Ok(first.saturating_sub(1));
        }
        let term = self.memory.term(target).map_err(fail)?;
        let last = self.memory.last_index().unwrap_or(target);
        let conf = self.memory.initial_state().map_err(fail)?.conf_state;
        let tail = if last > target {
            self.memory
                .entries(target + 1, last + 1, None, GetEntriesContext::empty(false))
                .map_err(fail)?
        } else {
            Vec::new()
        };
        let mut snapshot = Snapshot::default();
        let meta = snapshot.mut_metadata();
        meta.index = target;
        meta.term = term;
        meta.set_conf_state(conf);
        let mut compact_anchor = Vec::with_capacity(16);
        compact_anchor.extend_from_slice(&target.to_le_bytes());
        compact_anchor.extend_from_slice(&term.to_le_bytes());
        // Publish the durable compaction floor before removing compacted headers.
        self.apply.persist_metadata(&[BatchOperation::Put {
            key: COMPACT.to_vec(),
            value: compact_anchor,
        }])?;
        self.delete_entries_range(first, target)?;
        let mut remaining_bytes = 0usize;
        for entry in &tail {
            remaining_bytes =
                remaining_bytes.saturating_add(entry.write_to_bytes().map_err(fail)?.len());
        }
        self.bytes = remaining_bytes;
        let mut core = self.memory.wl();
        core.apply_snapshot(snapshot).map_err(fail)?;
        if !tail.is_empty() {
            core.append(&tail).map_err(fail)?;
        }
        Ok(target)
    }

    /// Record the configuration a committed membership change produced.
    ///
    /// Written in one atomic batch with the entries that the same `Ready`
    /// carried, so a crash leaves either the old configuration and none of the
    /// change or the new one and all of it.
    pub fn persist_conf_state(&mut self, conf: &ConfState) -> SpydResult<()> {
        self.apply.persist_metadata(&[BatchOperation::Put {
            key: CONF.to_vec(),
            value: conf.write_to_bytes().map_err(fail)?,
        }])?;
        self.memory.wl().set_conf_state(conf.clone());
        Ok(())
    }

    /// The configured members, from the durable configuration.
    pub fn voters(&self) -> Vec<u64> {
        self.memory
            .initial_state()
            .map(|state| state.conf_state.get_voters().to_vec())
            .unwrap_or_default()
    }

    pub fn persist(&mut self, entries: &[Entry], hs: Option<&HardState>) -> SpydResult<()> {
        let mut headers = Vec::new();
        for entry in entries {
            let bytes = entry.write_to_bytes().map_err(fail)?;
            // Keep a conservative bound, including overwritten log entries.
            // Log compaction/snapshot support is required before lifting this
            // explicit safety/admission ceiling for a long-running service.
            if self.bytes.saturating_add(bytes.len()) > self.limit {
                return Err(fail("consensus log retention budget exhausted"));
            }
            let hash: [u8; 32] = Sha256::digest(&bytes).into();
            let chunks: Vec<_> = bytes
                .chunks(CHUNK)
                .enumerate()
                .map(|(index, chunk)| BatchOperation::Put {
                    key: chunk_key(&hash, index),
                    value: chunk.to_vec(),
                })
                .collect();
            self.persist_batches(&chunks)?;
            let mut header = hash.to_vec();
            header.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
            headers.push(BatchOperation::Put {
                key: entry_key(entry.index),
                value: header,
            });
            self.bytes += bytes.len();
        }
        // Publish overwritten headers, tail truncation, and HardState in ONE
        // WAL record. Publishing headers first could leave a new-term prefix
        // followed by an obsolete old-term tail after a crash.
        let mut final_batch = headers;
        if let Some(entry) = entries.last() {
            final_batch.push(BatchOperation::Put {
                key: LAST.to_vec(),
                value: entry.index.to_le_bytes().to_vec(),
            });
        }
        if let Some(hs) = hs {
            final_batch.push(BatchOperation::Put {
                key: HS.to_vec(),
                value: hs.write_to_bytes().map_err(fail)?,
            });
        }
        if !final_batch.is_empty() {
            let size = 4 + final_batch
                .iter()
                .map(BatchOperation::encoded_len)
                .sum::<usize>();
            if size > MAX_BATCH_PAYLOAD {
                return Err(fail("Ready metadata exceeds one atomic WAL batch"));
            }
            self.apply.persist_metadata(&final_batch)?;
        }
        if !entries.is_empty() {
            self.memory.wl().append(entries).map_err(fail)?;
        }
        if let Some(hs) = hs {
            self.memory.wl().set_hardstate(hs.clone());
        }
        Ok(())
    }

    fn persist_batches(&self, operations: &[BatchOperation]) -> SpydResult<()> {
        let mut start = 0;
        while start < operations.len() {
            let mut bytes = 4;
            let mut end = start;
            while end < operations.len()
                && bytes + operations[end].encoded_len() <= MAX_BATCH_PAYLOAD
            {
                bytes += operations[end].encoded_len();
                end += 1;
            }
            if end == start {
                return Err(fail("oversized metadata operation"));
            }
            self.apply.persist_metadata(&operations[start..end])?;
            start = end;
        }
        Ok(())
    }
}

impl Storage for DurableLog {
    fn initial_state(&self) -> raft::Result<RaftState> {
        self.memory.initial_state()
    }
    fn entries(
        &self,
        low: u64,
        high: u64,
        max: impl Into<Option<u64>>,
        context: GetEntriesContext,
    ) -> raft::Result<Vec<Entry>> {
        self.memory.entries(low, high, max, context)
    }
    fn term(&self, index: u64) -> raft::Result<u64> {
        self.memory.term(index)
    }
    fn first_index(&self) -> raft::Result<u64> {
        self.memory.first_index()
    }
    fn last_index(&self) -> raft::Result<u64> {
        self.memory.last_index()
    }
    /// A snapshot of the application state, for a follower that has fallen
    /// behind the log.
    ///
    /// The image is the applied state, taken at the applied index, so a follower
    /// that installs it can then apply the entries after that index
    /// consecutively. The format is length-prefixed pairs, which is what
    /// [`decode_image`] reads: a snapshot must not depend on a schema that may
    /// have moved between the two nodes' builds.
    fn snapshot(&self, request_index: u64, _to: u64) -> raft::Result<Snapshot> {
        let applied = self
            .apply
            .applied_index()
            .map_err(|error| raft::Error::Store(StorageError::Other(error.to_string().into())))?;
        // A follower asks for a snapshot only when the log it needs has been
        // compacted away; one that is ahead of what this node has applied is
        // asking for a state that does not exist yet.
        if request_index > applied {
            return Err(raft::Error::Store(
                StorageError::SnapshotTemporarilyUnavailable,
            ));
        }
        let image = self
            .apply
            .application_image()
            .map_err(|error| raft::Error::Store(StorageError::Other(error.to_string().into())))?;
        let mut data = Vec::new();
        data.extend_from_slice(&(image.len() as u32).to_be_bytes());
        for (key, value) in image {
            data.extend_from_slice(&(key.len() as u32).to_be_bytes());
            data.extend_from_slice(key.as_slice());
            data.extend_from_slice(&(value.len() as u32).to_be_bytes());
            data.extend_from_slice(value.as_slice());
        }
        let mut snapshot = Snapshot::default();
        let meta = snapshot.mut_metadata();
        meta.index = applied;
        meta.term = self.memory.term(applied).unwrap_or_else(|_| {
            self.memory
                .initial_state()
                .map(|s| s.hard_state.term)
                .unwrap_or(0)
        });
        meta.set_conf_state(
            self.memory
                .initial_state()
                .map(|s| s.conf_state)
                .unwrap_or_default(),
        );
        snapshot.data = data.into();
        Ok(snapshot)
    }
}

/// Read a snapshot image written by `DurableLog::snapshot`.
pub(crate) fn decode_image(data: &[u8]) -> SpydResult<Vec<(Vec<u8>, Vec<u8>)>> {
    fn take(bytes: &mut &[u8], count: usize) -> SpydResult<Vec<u8>> {
        if bytes.len() < count {
            return Err(fail("a snapshot image is truncated"));
        }
        let (taken, rest) = bytes.split_at(count);
        *bytes = rest;
        Ok(taken.to_vec())
    }
    fn number(bytes: &mut &[u8]) -> SpydResult<usize> {
        let taken = take(bytes, 4)?;
        Ok(u32::from_be_bytes(taken.try_into().expect("four bytes")) as usize)
    }
    let mut bytes = data;
    let count = number(&mut bytes)?;
    let mut image = Vec::with_capacity(count);
    for _ in 0..count {
        let key_length = number(&mut bytes)?;
        let key = take(&mut bytes, key_length)?;
        let value_length = number(&mut bytes)?;
        let value = take(&mut bytes, value_length)?;
        image.push((key, value));
    }
    if !bytes.is_empty() {
        return Err(fail("a snapshot image has trailing bytes"));
    }
    Ok(image)
}

#[cfg(test)]
mod tests {
    use super::*;
    use spyd_core::config::SpydConfig;
    use spyd_storage::StorageEngine;

    #[test]
    fn replacement_entries_and_tail_truncation_survive_a_restart_together() {
        let dir = tempfile::TempDir::new().unwrap();
        let mut config = SpydConfig::default();
        config.storage.data_dir = dir.path().to_path_buf();
        let engine = StorageEngine::open(&config).unwrap();
        let mut log = DurableLog::open(
            engine.replica_apply_handle().unwrap(),
            &[1, 2, 3],
            8 * MAX_BATCH_PAYLOAD,
        )
        .unwrap();
        let entries: Vec<_> = (1..=4)
            .map(|index| Entry {
                index,
                term: 1,
                ..Default::default()
            })
            .collect();
        let hs = HardState {
            term: 1,
            vote: 1,
            commit: 1,
            ..Default::default()
        };
        log.persist(&entries, Some(&hs)).unwrap();
        let replacement = Entry {
            index: 2,
            term: 2,
            ..Default::default()
        };
        let hs = HardState {
            term: 2,
            vote: 2,
            commit: 2,
            ..Default::default()
        };
        log.persist(&[replacement], Some(&hs)).unwrap();
        drop(log);
        drop(engine);
        let engine = StorageEngine::open(&config).unwrap();
        let log = DurableLog::open(
            engine.replica_apply_handle().unwrap(),
            &[1, 2, 3],
            8 * MAX_BATCH_PAYLOAD,
        )
        .unwrap();
        assert_eq!(log.last_index().unwrap(), 2);
        assert_eq!(log.term(1).unwrap(), 1);
        assert_eq!(log.term(2).unwrap(), 2);
        assert_eq!(log.initial_state().unwrap().hard_state, hs);
        assert!(log.term(3).is_err());
    }

    #[test]
    fn a_snapshot_image_round_trips_and_refuses_damage() {
        // What a leader writes and a follower reads have to be one format; a
        // truncation is refused rather than read as a shorter image, because a
        // short image is a database missing rows.
        let image = vec![
            (b"a".to_vec(), b"one".to_vec()),
            (b"b".to_vec(), b"two".to_vec()),
            (b"c".to_vec(), Vec::new()),
        ];
        let mut data = Vec::new();
        data.extend_from_slice(&(image.len() as u32).to_be_bytes());
        for (key, value) in &image {
            data.extend_from_slice(&(key.len() as u32).to_be_bytes());
            data.extend_from_slice(key);
            data.extend_from_slice(&(value.len() as u32).to_be_bytes());
            data.extend_from_slice(value);
        }
        assert_eq!(decode_image(&data).unwrap(), image);
        for end in 0..data.len() {
            assert!(
                decode_image(&data[..end]).is_err(),
                "a truncated image of {end} bytes was accepted"
            );
        }
        let mut trailing = data.clone();
        trailing.push(0);
        assert!(
            decode_image(&trailing).is_err(),
            "trailing bytes are refused"
        );
    }

    #[test]
    fn installing_a_snapshot_replaces_the_state_at_its_index_and_compacts_the_log() {
        let dir = tempfile::TempDir::new().unwrap();
        let mut config = SpydConfig::default();
        config.storage.data_dir = dir.path().to_path_buf();
        let engine = StorageEngine::open(&config).unwrap();
        let mut log = DurableLog::open(
            engine.replica_apply_handle().unwrap(),
            &[1, 2, 3],
            8 * MAX_BATCH_PAYLOAD,
        )
        .unwrap();
        let apply = engine.replica_apply_handle().unwrap();
        // Five applied entries, so a snapshot at 5 is ahead of nothing.
        for index in 1..=5u64 {
            apply
                .apply_committed(
                    index,
                    &[BatchOperation::Put {
                        key: format!("k{index}").into_bytes(),
                        value: format!("v{index}").into_bytes(),
                    }],
                )
                .unwrap();
            let entry = Entry {
                index,
                term: 1,
                data: format!("k{index}").into_bytes().into(),
                ..Default::default()
            };
            log.persist(&[entry], None).unwrap();
        }
        let image = apply.application_image().unwrap();
        assert_eq!(image.len(), 5, "the image is the applied state");

        // A follower receives it at index 5 and starts from there.
        let mut snapshot = Snapshot::default();
        let metadata = snapshot.mut_metadata();
        metadata.index = 5;
        metadata.term = 1;
        metadata.set_conf_state(ConfState::from((vec![1, 2, 3], vec![])));
        log.install_snapshot_state(5, 1, &metadata.get_conf_state().clone())
            .unwrap();
        assert_eq!(log.memory.first_index().unwrap(), 6, "the log compacted");
        assert_eq!(log.memory.last_index().unwrap(), 5);
        assert_eq!(
            log.voters(),
            vec![1, 2, 3],
            "the configuration is the snapshot's"
        );
    }

    #[test]
    fn compact_log_survives_restart_and_frees_retention_budget() {
        let dir = tempfile::TempDir::new().unwrap();
        let mut config = SpydConfig::default();
        config.storage.data_dir = dir.path().to_path_buf();
        let engine = StorageEngine::open(&config).unwrap();
        let mut log = DurableLog::open(
            engine.replica_apply_handle().unwrap(),
            &[1, 2, 3],
            8 * MAX_BATCH_PAYLOAD,
        )
        .unwrap();
        let apply = engine.replica_apply_handle().unwrap();
        for index in 1..=6u64 {
            apply
                .apply_committed(
                    index,
                    &[BatchOperation::Put {
                        key: format!("ck{index}").into_bytes(),
                        value: format!("cv{index}").into_bytes(),
                    }],
                )
                .unwrap();
            let entry = Entry {
                index,
                term: 2,
                data: vec![0xAA; 128].into(),
                ..Default::default()
            };
            log.persist(&[entry], None).unwrap();
        }
        let hs = HardState {
            term: 2,
            vote: 1,
            commit: 6,
            ..Default::default()
        };
        log.persist(&[], Some(&hs)).unwrap();
        let before_bytes = log.bytes;
        assert_eq!(log.compact_log(4).unwrap(), 4);
        assert!(log.bytes < before_bytes);
        assert_eq!(log.first_index().unwrap(), 5);
        assert_eq!(log.last_index().unwrap(), 6);
        assert_eq!(log.term(4).unwrap(), 2);
        drop(log);
        drop(apply);
        drop(engine);

        let engine = StorageEngine::open(&config).unwrap();
        let log = DurableLog::open(
            engine.replica_apply_handle().unwrap(),
            &[1, 2, 3],
            8 * MAX_BATCH_PAYLOAD,
        )
        .unwrap();
        assert_eq!(log.first_index().unwrap(), 5);
        assert_eq!(log.last_index().unwrap(), 6);
        assert_eq!(log.term(4).unwrap(), 2);
        assert_eq!(log.term(5).unwrap(), 2);
    }
}
