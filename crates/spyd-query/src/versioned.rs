//! Persistent multi-version values and snapshot visibility.
//!
//! Data keys keep one value, but that value is a small version list. Each
//! committed write appends a version tagged with a durable commit sequence.
//! A reader carries a snapshot sequence and sees the newest version at or
//! below it. Catalog and sequence keys are deliberately not versioned: they
//! are changed by the catalog and sequence protocols, not by row transactions.
//!
//! Each commit validates and publishes its changes and clock record in sequence
//! order. Local commits can then share a WAL durability wait. Snapshot readers
//! see only the completed prefix. Superseded versions are written to history
//! so a hot key only rewrites its current version.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::Mutex;
use sha2::{Digest, Sha256};

use spyd_core::error::QueryError;
use spyd_core::{SpydError, SpydResult};
use spyd_storage::{BatchOperation, ScanBatch};

use crate::catalog::{CATALOG_NAMESPACE, DATA_NAMESPACE};
use crate::store::Store;

const MAGIC: &[u8; 4] = b"MVCC";
const HEAD_MAGIC: &[u8; 4] = b"MVH3";
const HEAD_V2_MAGIC: &[u8; 4] = b"MVH2";
const HISTORY_MAGIC: &[u8; 8] = b"HISTORY3";
const CLOCK_KEY: &[u8] = &[0x7F, b'C'];
const FLOOR_KEY: &[u8] = &[0x7F, b'F'];
const MAX_VERSIONS: usize = 1_024;
/// Namespace of the out-of-line version history. It is outside the data,
/// catalog, and clock namespaces, so ordinary scans never see it.
const HISTORY_NAMESPACE: u8 = 0x7D;
const HISTORY_MARKER: u8 = b'H';
/// Namespace of out-of-line value chunks.
const VALUE_NAMESPACE: u8 = 0x7C;
const VALUE_MARKER: u8 = b'V';
const VALUE_MARKER_8K: u8 = b'W';
/// The mutable head keeps the current version and, while both are small, the
/// version it superseded; older versions are appended once to history. A key
/// that is written once and then deleted, as most index entries are, so
/// costs one record per write, and a hot key still rewrites a small head.
/// Existing larger heads migrate on their next write.
const HEAD_VERSIONS: usize = 2;
/// A head holds a superseded version only while it stays this small.
const HEAD_BYTES: usize = 512;
/// Values up to this size stay inline in a version.
pub(crate) const INLINE_VALUE_BYTES: usize = 4_096;
/// Historical 4 KiB chunk size for backward-compatible reads of existing stores.
#[cfg_attr(not(test), allow(dead_code))]
const LEGACY_CHUNK_BYTES: usize = 4_096;
/// Target size of one out-of-line chunk (two chunks pack cleanly per 16 KiB leaf page).
const CHUNK_BYTES: usize = 8_064;
const _: () = assert!(CHUNK_BYTES + 2 + 32 + 4 <= spyd_storage::MAX_ENTRY_PAYLOAD);
const _: () = assert!(LEGACY_CHUNK_BYTES != CHUNK_BYTES);
/// Largest value that a single version may store out of line.
pub(crate) const MAX_CHUNKED_VALUE: usize = 64 * 1024 * 1024;

/// What one prepared distributed transaction holds until it is decided.
///
/// A participant validates the footprint when it prepares and then keeps it
/// locked, so the commit it promised cannot fail afterwards: no other commit
/// may write a key the transaction wrote or read, write into a range it
/// scanned, or change the catalog under a transaction that changes the
/// catalog.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct PreparedFootprint {
    pub(crate) writes: HashSet<Vec<u8>>,
    pub(crate) reads: HashSet<Vec<u8>>,
    pub(crate) ranges: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    pub(crate) catalog: bool,
}

impl PreparedFootprint {
    /// Whether a foreign write of `key` would invalidate this transaction.
    fn guards(&self, key: &[u8]) -> bool {
        self.writes.contains(key)
            || self.reads.contains(key)
            || self
                .ranges
                .iter()
                .any(|(start, end)| in_range(key, start, end.as_deref()))
    }

    /// Whether two prepared transactions could not both commit.
    fn overlaps(&self, other: &PreparedFootprint) -> bool {
        (self.catalog && other.catalog)
            || self.writes.iter().any(|key| other.guards(key))
            || other.writes.iter().any(|key| self.guards(key))
    }
}

fn in_range(key: &[u8], start: &[u8], end: Option<&[u8]>) -> bool {
    key >= start && end.is_none_or(|end| key < end)
}

/// The footprints of every prepared distributed transaction, by transaction.
#[derive(Debug, Default)]
pub(crate) struct PreparedLocks {
    holders: HashMap<u64, PreparedFootprint>,
}

impl PreparedLocks {
    /// The prepared transaction, other than `owner`, that a write of `key`
    /// would break.
    fn write_holder(&self, key: &[u8], owner: Option<u64>) -> Option<u64> {
        self.holders
            .iter()
            .find(|(transaction, footprint)| Some(**transaction) != owner && footprint.guards(key))
            .map(|(transaction, _)| *transaction)
    }

    /// The prepared transaction, other than `owner`, that holds the catalog.
    fn catalog_holder(&self, owner: Option<u64>) -> Option<u64> {
        self.holders
            .iter()
            .find(|(transaction, footprint)| Some(**transaction) != owner && footprint.catalog)
            .map(|(transaction, _)| *transaction)
    }
}

/// The durable allocator for commit sequence numbers.
pub(crate) struct CommitClock {
    next: Mutex<u64>,
    /// The durable, published prefix. Allocation may run ahead while multiple
    /// local WAL records share a flush; snapshots must never use that suffix.
    durable: AtomicU64,
    floor: Mutex<u64>,
    /// Footprints of prepared distributed transactions. It is read or changed
    /// only while `next` is held, so it is ordered with every commit.
    prepared: Mutex<PreparedLocks>,
}

impl CommitClock {
    pub(crate) fn load(base: &dyn Store) -> SpydResult<CommitClock> {
        let next = match base.get(CLOCK_KEY)? {
            Some(bytes) if bytes.len() == 8 => {
                u64::from_le_bytes(bytes.as_slice().try_into().expect("eight bytes"))
            }
            Some(_) => {
                return Err(SpydError::Corruption(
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
                return Err(SpydError::Corruption(
                    "the version retention floor is damaged".to_owned(),
                ));
            }
            None => 0,
        };
        Ok(CommitClock {
            next: Mutex::new(next.max(1)),
            durable: AtomicU64::new(next.max(1) - 1),
            floor: Mutex::new(floor),
            prepared: Mutex::new(PreparedLocks::default()),
        })
    }

    pub(crate) fn reload(&self, base: &dyn Store) -> SpydResult<()> {
        let loaded = Self::load(base)?;
        let next = *loaded.next.lock();
        let floor = *loaded.floor.lock();
        *self.next.lock() = next;
        self.durable
            .store(next.saturating_sub(1), Ordering::Release);
        *self.floor.lock() = floor;
        Ok(())
    }

    pub(crate) fn current(&self) -> u64 {
        self.durable.load(Ordering::Acquire)
    }

    pub(crate) fn floor(&self) -> u64 {
        *self.floor.lock()
    }

    /// Find the prepared participant that is entitled to write this key.
    pub(crate) fn prepared_write_holder(&self, key: &[u8]) -> Option<u64> {
        let _next = self.next.lock();
        let prepared = self.prepared.lock();
        prepared
            .holders
            .iter()
            .find(|(_, footprint)| footprint.writes.contains(key))
            .map(|(&holder, _)| holder)
    }

    /// How many distributed transactions are prepared and undecided here.
    pub(crate) fn prepared_count(&self) -> usize {
        let _next = self.next.lock();
        self.prepared.lock().holders.len()
    }

    /// Register a footprint that was validated before a restart. Used when a
    /// database reopens with prepared intents still stored, before it serves.
    pub(crate) fn restore_prepared(&self, transaction: u64, footprint: PreparedFootprint) {
        let _next = self.next.lock();
        self.prepared.lock().holders.insert(transaction, footprint);
    }

    pub(crate) fn advance_floor(&self, floor: u64) {
        let mut current = self.floor.lock();
        if floor > *current {
            *current = floor;
        }
    }
}

#[derive(Debug, Clone)]
enum StoredValue {
    Inline(Vec<u8>),
    Chunked(ChunkRef),
}

#[derive(Debug, Clone)]
struct ChunkRef {
    hash: [u8; 32],
    length: u64,
    chunk_size: u32,
    chunks: u32,
}

#[derive(Debug, Clone)]
struct Version {
    sequence: u64,
    time: i64,
    tombstone: bool,
    value: StoredValue,
}

#[derive(Debug, Clone)]
struct Head {
    versions: Vec<Version>,
    history_head: u64,
}

#[derive(Debug, Clone)]
struct HistoryEntry {
    time: i64,
    tombstone: bool,
    previous: u64,
    value: StoredValue,
}

fn corrupt(message: impl Into<String>) -> SpydError {
    SpydError::Corruption(message.into())
}

fn key_hash(key: &[u8]) -> [u8; 32] {
    Sha256::digest(key).into()
}

fn history_key(hash: &[u8; 32], sequence: u64) -> Vec<u8> {
    let mut key = Vec::with_capacity(2 + 32 + 8);
    key.push(HISTORY_NAMESPACE);
    key.push(HISTORY_MARKER);
    key.extend_from_slice(hash);
    key.extend_from_slice(&sequence.to_be_bytes());
    key
}

fn history_owner_key(hash: &[u8; 32]) -> Vec<u8> {
    let mut key = vec![HISTORY_NAMESPACE, b'K'];
    key.extend_from_slice(hash);
    key
}

fn history_range() -> (Vec<u8>, Vec<u8>) {
    let start = vec![HISTORY_NAMESPACE, HISTORY_MARKER];
    let mut end = start.clone();
    end[1] = HISTORY_MARKER.saturating_add(1);
    (start, end)
}

fn history_sequence(key: &[u8]) -> Option<u64> {
    if key.len() != 2 + 32 + 8 || key[0] != HISTORY_NAMESPACE || key[1] != HISTORY_MARKER {
        return None;
    }
    Some(u64::from_be_bytes(key[34..42].try_into().ok()?))
}

const CHECKPOINT_MARKER: u8 = b'T';
const FORMAT_KEY: &[u8] = &[0x7F, b'V'];
const FORMAT_VERSION: u64 = 3;

/// Refuse a store written by a newer format and stamp an unmarked store.
/// Older binaries do not read this marker, so rollback still requires a
/// pre-upgrade backup; a newer binary never opens a format it cannot know.
pub(crate) fn prepare_format(base: &dyn Store) -> SpydResult<()> {
    let stored = match base.get(FORMAT_KEY)? {
        Some(bytes) => {
            let bytes: [u8; 8] = bytes
                .as_slice()
                .try_into()
                .map_err(|_| corrupt("the on-disk format marker is damaged"))?;
            Some(u64::from_le_bytes(bytes))
        }
        None => None,
    };
    if stored.is_some_and(|version| version > FORMAT_VERSION) {
        return Err(SpydError::InvalidArgument(format!(
            "the store uses on-disk format {} but this build reads up to {FORMAT_VERSION}; \
             upgrade SpydDB instead of opening it with an older binary",
            stored.expect("checked")
        )));
    }
    if stored != Some(FORMAT_VERSION) {
        base.write_batch(&[BatchOperation::Put {
            key: FORMAT_KEY.to_vec(),
            value: FORMAT_VERSION.to_le_bytes().to_vec(),
        }])?;
    }
    Ok(())
}

fn checkpoint_key(sequence: u64) -> Vec<u8> {
    let mut key = Vec::with_capacity(10);
    key.push(0x7F);
    key.push(CHECKPOINT_MARKER);
    key.extend_from_slice(&sequence.to_be_bytes());
    key
}

fn checkpoint_range() -> (Vec<u8>, Vec<u8>) {
    let start = vec![0x7F, CHECKPOINT_MARKER];
    let mut end = start.clone();
    end[1] = CHECKPOINT_MARKER.saturating_add(1);
    (start, end)
}

fn checkpoint_sequence(key: &[u8]) -> Option<u64> {
    if key.len() != 10 || key[0] != 0x7F || key[1] != CHECKPOINT_MARKER {
        return None;
    }
    Some(u64::from_be_bytes(key[2..10].try_into().ok()?))
}

/// Record a sequence/time anchor for time-based retention. The collector
/// writes one at each run, so the index grows at the collection interval,
/// not once per commit.
pub(crate) fn record_checkpoint(base: &dyn Store, sequence: u64, time: i64) -> SpydResult<()> {
    base.write_batch(&[BatchOperation::Put {
        key: checkpoint_key(sequence),
        value: time.to_le_bytes().to_vec(),
    }])
}

/// The newest checkpoint whose time is at or below `cutoff`.
pub(crate) fn latest_checkpoint_at_time(
    base: &dyn Store,
    cutoff: i64,
) -> SpydResult<Option<(u64, i64)>> {
    let (start, end) = checkpoint_range();
    let mut resume = None;
    let mut latest: Option<(u64, i64)> = None;
    loop {
        let batch = base.scan_batch(resume.as_deref().unwrap_or(&start), Some(&end), 512)?;
        for (key, value) in batch.entries {
            let Some(sequence) = checkpoint_sequence(&key) else {
                continue;
            };
            let bytes: [u8; 8] = value
                .as_slice()
                .try_into()
                .map_err(|_| corrupt("a GC checkpoint is damaged"))?;
            let time = i64::from_le_bytes(bytes);
            if time <= cutoff && latest.as_ref().is_none_or(|(latest, _)| sequence > *latest) {
                latest = Some((sequence, time));
            }
        }
        match batch.resume {
            Some(next) => resume = Some(next),
            None => break,
        }
    }
    Ok(latest)
}

/// Remove checkpoints below the retention floor. The floor itself is kept:
/// a later cutoff with no newer checkpoint can still select it.
pub(crate) fn collect_checkpoints(base: &dyn Store, floor: u64) -> SpydResult<u64> {
    let (start, end) = checkpoint_range();
    let mut resume = None;
    let mut removed = 0u64;
    loop {
        let batch = base.scan_batch(resume.as_deref().unwrap_or(&start), Some(&end), 512)?;
        let operations: Vec<BatchOperation> = batch
            .entries
            .into_iter()
            .filter_map(|(key, _)| {
                let sequence = checkpoint_sequence(&key)?;
                (sequence < floor).then_some(BatchOperation::Delete { key })
            })
            .collect();
        removed = removed.saturating_add(operations.len() as u64);
        if !operations.is_empty() {
            base.write_batch(&operations)?;
        }
        match batch.resume {
            Some(next) => resume = Some(next),
            None => break,
        }
    }
    Ok(removed)
}

fn is_head(raw: &[u8]) -> bool {
    raw.starts_with(HEAD_MAGIC) || raw.starts_with(HEAD_V2_MAGIC)
}

fn chunk_marker(chunk_size: u32) -> u8 {
    if chunk_size == CHUNK_BYTES as u32 {
        VALUE_MARKER_8K
    } else {
        VALUE_MARKER
    }
}

fn chunk_key(marker: u8, hash: &[u8; 32], index: u32) -> Vec<u8> {
    let mut key = Vec::with_capacity(2 + 32 + 4);
    key.push(VALUE_NAMESPACE);
    key.push(marker);
    key.extend_from_slice(hash);
    key.extend_from_slice(&index.to_be_bytes());
    key
}

fn chunk_range(marker: u8, hash: &[u8; 32]) -> (Vec<u8>, Vec<u8>) {
    let mut prefix = Vec::with_capacity(2 + 32);
    prefix.push(VALUE_NAMESPACE);
    prefix.push(marker);
    prefix.extend_from_slice(hash);
    let end = crate::catalog::prefix_end(&prefix)
        .expect("value namespace prefix always has an exclusive upper bound");
    prefix.extend_from_slice(&0u32.to_be_bytes());
    (prefix, end)
}

fn value_range() -> (Vec<u8>, Vec<u8>) {
    let start = vec![VALUE_NAMESPACE, VALUE_MARKER];
    let mut end = start.clone();
    end[1] = VALUE_MARKER_8K.saturating_add(1);
    (start, end)
}

fn value_hash(key: &[u8]) -> Option<[u8; 32]> {
    if key.len() != 2 + 32 + 4
        || key[0] != VALUE_NAMESPACE
        || !matches!(key[1], VALUE_MARKER | VALUE_MARKER_8K)
    {
        return None;
    }
    key[2..34].try_into().ok()
}

fn version_size(version: &Version) -> usize {
    8 + 8
        + 1
        + match &version.value {
            StoredValue::Inline(bytes) => 1 + 4 + bytes.len(),
            StoredValue::Chunked(_) => 1 + 32 + 8 + 4 + 4,
        }
}

fn encode_value(out: &mut Vec<u8>, value: &StoredValue) {
    match value {
        StoredValue::Inline(bytes) => {
            out.push(0);
            out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
            out.extend_from_slice(bytes);
        }
        StoredValue::Chunked(chunk) => {
            out.push(1);
            out.extend_from_slice(&chunk.hash);
            out.extend_from_slice(&chunk.length.to_le_bytes());
            out.extend_from_slice(&chunk.chunk_size.to_le_bytes());
            out.extend_from_slice(&chunk.chunks.to_le_bytes());
        }
    }
}

fn decode_value(input: &mut &[u8]) -> SpydResult<StoredValue> {
    let tag = input
        .first()
        .copied()
        .ok_or_else(|| corrupt("a version value is truncated"))?;
    *input = &input[1..];
    match tag {
        0 => {
            let length = read_u32(input).ok_or_else(|| corrupt("a version value is truncated"))?;
            let length = length as usize;
            if input.len() < length {
                return Err(corrupt("a version value is truncated"));
            }
            let bytes = input[..length].to_vec();
            *input = &input[length..];
            Ok(StoredValue::Inline(bytes))
        }
        1 => {
            let hash: [u8; 32] = input
                .get(..32)
                .ok_or_else(|| corrupt("a chunk reference is truncated"))?
                .try_into()
                .map_err(|_| corrupt("a chunk reference is damaged"))?;
            *input = &input[32..];
            let length =
                read_u64(input).ok_or_else(|| corrupt("a chunk reference is truncated"))?;
            let chunk_size =
                read_u32(input).ok_or_else(|| corrupt("a chunk reference is truncated"))?;
            let chunks =
                read_u32(input).ok_or_else(|| corrupt("a chunk reference is truncated"))?;
            Ok(StoredValue::Chunked(ChunkRef {
                hash,
                length,
                chunk_size,
                chunks,
            }))
        }
        _ => Err(corrupt("a version value has an unknown tag")),
    }
}

fn resolve_value(base: &dyn Store, value: &StoredValue) -> SpydResult<Vec<u8>> {
    let StoredValue::Chunked(chunk) = value else {
        return match value {
            StoredValue::Inline(bytes) => Ok(bytes.clone()),
            StoredValue::Chunked(_) => unreachable!(),
        };
    };
    let last_min =
        u64::from(chunk.chunks.saturating_sub(1)).checked_mul(u64::from(chunk.chunk_size));
    let max_end = u64::from(chunk.chunks).checked_mul(u64::from(chunk.chunk_size));
    if chunk.length == 0
        || chunk.length > MAX_CHUNKED_VALUE as u64
        || chunk.chunk_size == 0
        || chunk.chunks == 0
        || max_end.is_none_or(|cap| cap < chunk.length)
        || last_min.is_none_or(|low| low >= chunk.length)
    {
        return Err(corrupt("a chunk reference is inconsistent"));
    }

    let marker = chunk_marker(chunk.chunk_size);
    let (start, end) = chunk_range(marker, &chunk.hash);
    let mut bytes = Vec::with_capacity(chunk.length as usize);
    let mut hasher = Sha256::new();
    let mut expected_index = 0u32;
    let mut resume: Option<Vec<u8>> = None;

    loop {
        let batch = base.scan_batch(resume.as_deref().unwrap_or(&start), Some(&end), 256)?;
        for (key, raw) in batch.entries {
            if key.len() != 2 + 32 + 4
                || key[0] != VALUE_NAMESPACE
                || key[1] != marker
                || key[2..34] != chunk.hash
            {
                return Err(corrupt("a value chunk set has unexpected chunks"));
            }
            let idx = u32::from_be_bytes(
                key[34..38]
                    .try_into()
                    .map_err(|_| corrupt("a value chunk key is damaged"))?,
            );
            if idx != expected_index {
                return Err(corrupt(if idx > expected_index {
                    "a value chunk is missing"
                } else {
                    "a value chunk set has unexpected chunks"
                }));
            }
            let next_len = bytes
                .len()
                .checked_add(raw.len())
                .filter(|&len| (len as u64) <= chunk.length)
                .ok_or_else(|| corrupt("a value chunk set has the wrong length"))?;
            let _ = next_len;
            hasher.update(&raw);
            bytes.extend_from_slice(&raw);
            expected_index = expected_index
                .checked_add(1)
                .ok_or_else(|| corrupt("a value chunk set has unexpected chunks"))?;
        }
        match batch.resume {
            Some(next) => resume = Some(next),
            None => break,
        }
    }

    if expected_index != chunk.chunks {
        return Err(corrupt("a value chunk is missing"));
    }
    if bytes.len() as u64 != chunk.length {
        return Err(corrupt("a value chunk set has the wrong length"));
    }
    if hasher.finalize().as_slice() != chunk.hash {
        return Err(corrupt("a value chunk set does not match its hash"));
    }
    Ok(bytes)
}

/// Write a value out of line when it exceeds the inline budget. Chunks are
/// written before the version that references them; a crash in between leaves
/// unreferenced chunks that the value sweep removes.
fn externalize(base: &dyn Store, value: &[u8]) -> SpydResult<StoredValue> {
    if value.len() <= INLINE_VALUE_BYTES {
        return Ok(StoredValue::Inline(value.to_vec()));
    }
    if value.len() > MAX_CHUNKED_VALUE {
        return Err(QueryError::ResourceBudgetExceeded(format!(
            "a value takes {} bytes, more than the {MAX_CHUNKED_VALUE} that one version may store",
            value.len()
        ))
        .into());
    }
    let hash: [u8; 32] = Sha256::digest(value).into();
    let chunks = value.len().div_ceil(CHUNK_BYTES);
    let chunks = u32::try_from(chunks).map_err(|_| corrupt("a value has too many chunks"))?;
    let mut operations = Vec::with_capacity(256);
    let mut batch_bytes = 4usize; // The encoded operation-count prefix.
    for (index, chunk) in value.chunks(CHUNK_BYTES).enumerate() {
        let operation = BatchOperation::Put {
            key: chunk_key(VALUE_MARKER_8K, &hash, index as u32),
            value: chunk.to_vec(),
        };
        let bytes = operation.encoded_len();
        // Bound by actual encoded bytes so batches stay under MAX_BATCH_PAYLOAD.
        if batch_bytes + bytes > spyd_storage::MAX_BATCH_PAYLOAD && !operations.is_empty() {
            base.write_batch(&operations)?;
            operations.clear();
            batch_bytes = 4;
        }
        batch_bytes += bytes;
        operations.push(operation);
    }
    if !operations.is_empty() {
        base.write_batch(&operations)?;
    }
    Ok(StoredValue::Chunked(ChunkRef {
        hash,
        length: value.len() as u64,
        chunk_size: CHUNK_BYTES as u32,
        chunks,
    }))
}

fn encode_head(versions: &[Version], history_head: u64) -> SpydResult<Vec<u8>> {
    if versions.len() > MAX_VERSIONS {
        return Err(QueryError::ResourceBudgetExceeded(
            "a key holds more versions than one version head may keep".to_owned(),
        )
        .into());
    }
    let mut out = Vec::new();
    out.extend_from_slice(HEAD_MAGIC);
    out.extend_from_slice(&(versions.len() as u32).to_le_bytes());
    for version in versions {
        out.extend_from_slice(&version.sequence.to_le_bytes());
        out.extend_from_slice(&version.time.to_le_bytes());
        out.push(u8::from(version.tombstone));
        encode_value(&mut out, &version.value);
    }
    out.extend_from_slice(&history_head.to_le_bytes());
    if out.len() > spyd_storage::MAX_ENTRY_PAYLOAD {
        return Err(QueryError::ResourceBudgetExceeded(
            "the version head for one key exceeds the storage limit".to_owned(),
        )
        .into());
    }
    Ok(out)
}

fn decode_head(raw: &[u8]) -> SpydResult<Head> {
    let (mut input, tagged) = if raw.starts_with(HEAD_MAGIC) {
        (&raw[HEAD_MAGIC.len()..], true)
    } else if raw.starts_with(HEAD_V2_MAGIC) {
        (&raw[HEAD_V2_MAGIC.len()..], false)
    } else {
        return Err(corrupt("a version head has the wrong magic"));
    };
    let count = read_u32(&mut input).ok_or_else(|| corrupt("a version head is truncated"))?;
    if count as usize > MAX_VERSIONS {
        return Err(corrupt("a version head holds too many versions"));
    }
    let mut versions = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let sequence =
            read_u64(&mut input).ok_or_else(|| corrupt("a version head is truncated"))?;
        let time = read_i64(&mut input).ok_or_else(|| corrupt("a version head is truncated"))?;
        let tombstone = input
            .first()
            .copied()
            .ok_or_else(|| corrupt("a version head is truncated"))?;
        input = &input[1..];
        let value = if tagged {
            decode_value(&mut input)?
        } else {
            let length =
                read_u32(&mut input).ok_or_else(|| corrupt("a version head is truncated"))?;
            let length = length as usize;
            if input.len() < length {
                return Err(corrupt("a version head is truncated"));
            }
            let bytes = input[..length].to_vec();
            input = &input[length..];
            StoredValue::Inline(bytes)
        };
        versions.push(Version {
            sequence,
            time,
            tombstone: tombstone != 0,
            value,
        });
    }
    let history_head =
        read_u64(&mut input).ok_or_else(|| corrupt("a version head is truncated"))?;
    if !input.is_empty() {
        return Err(corrupt("a version head has trailing bytes"));
    }
    Ok(Head {
        versions,
        history_head,
    })
}

fn encode_history(version: &Version, previous: u64) -> SpydResult<Vec<u8>> {
    let mut out = Vec::with_capacity(8 + 8 + 1 + 8 + 53 + 4);
    out.extend_from_slice(HISTORY_MAGIC);
    out.extend_from_slice(&version.time.to_le_bytes());
    out.push(u8::from(version.tombstone));
    out.extend_from_slice(&previous.to_le_bytes());
    encode_value(&mut out, &version.value);
    if out.len() > spyd_storage::MAX_ENTRY_PAYLOAD {
        return Err(QueryError::ResourceBudgetExceeded(
            "one historical version exceeds the storage limit".to_owned(),
        )
        .into());
    }
    Ok(out)
}

fn decode_history(raw: &[u8]) -> SpydResult<HistoryEntry> {
    if raw.starts_with(HISTORY_MAGIC) {
        let mut input = &raw[HISTORY_MAGIC.len()..];
        let time = read_i64(&mut input).ok_or_else(|| corrupt("a history entry is truncated"))?;
        let tombstone = input
            .first()
            .copied()
            .ok_or_else(|| corrupt("a history entry is truncated"))?;
        input = &input[1..];
        let previous =
            read_u64(&mut input).ok_or_else(|| corrupt("a history entry is truncated"))?;
        let value = decode_value(&mut input)?;
        if !input.is_empty() {
            return Err(corrupt("a history entry has trailing bytes"));
        }
        return Ok(HistoryEntry {
            time,
            tombstone: tombstone != 0,
            previous,
            value,
        });
    }
    let mut input = raw;
    let time = read_i64(&mut input).ok_or_else(|| corrupt("a history entry is truncated"))?;
    let tombstone = input
        .first()
        .copied()
        .ok_or_else(|| corrupt("a history entry is truncated"))?;
    input = &input[1..];
    let previous = read_u64(&mut input).ok_or_else(|| corrupt("a history entry is truncated"))?;
    let length = read_u32(&mut input).ok_or_else(|| corrupt("a history entry is truncated"))?;
    let length = length as usize;
    if input.len() != length {
        return Err(corrupt("a history entry has the wrong length"));
    }
    Ok(HistoryEntry {
        time,
        tombstone: tombstone != 0,
        previous,
        value: StoredValue::Inline(input.to_vec()),
    })
}

/// Move the oldest inline versions into the history chain until the head is
/// under both its count and byte budgets. The chain is linked newest to
/// oldest, so an old snapshot can follow it without scanning the namespace.
fn spill_head(
    base: &dyn Store,
    key: &[u8],
    versions: &mut Vec<Version>,
    history_head: u64,
) -> SpydResult<(Vec<BatchOperation>, u64)> {
    let mut start = 0;
    let mut bytes: usize = versions.iter().map(version_size).sum();
    while versions.len() - start > 1
        && (versions.len() - start > HEAD_VERSIONS || bytes > HEAD_BYTES)
        && versions[start].sequence != 0
    {
        bytes = bytes.saturating_sub(version_size(&versions[start]));
        start += 1;
    }
    if start == 0 {
        return Ok((Vec::new(), history_head));
    }
    let digest = key_hash(key);
    let mut previous = history_head;
    let mut operations = Vec::with_capacity(start + 1);
    let owner = history_owner_key(&digest);
    match base.get(&owner)? {
        None => operations.push(BatchOperation::Put {
            key: owner,
            value: key.to_vec(),
        }),
        Some(existing) if existing != key => {
            return Err(corrupt("history owner does not match its key hash"));
        }
        Some(_) => {}
    }
    for version in &versions[..start] {
        operations.push(BatchOperation::Put {
            key: history_key(&digest, version.sequence),
            value: encode_history(version, previous)?,
        });
        previous = version.sequence;
    }
    versions.drain(..start);
    Ok((operations, previous))
}

/// A logically published transaction, waiting for its durable visibility point.
pub(crate) struct PublishedCommit<'a> {
    clock: &'a CommitClock,
    pub(crate) sequence: u64,
    completion: spyd_storage::WriteCompletion,
    owner: Option<u64>,
}
impl<'a> PublishedCommit<'a> {
    pub(crate) fn read_only(clock: &'a CommitClock) -> Self {
        Self {
            clock,
            sequence: clock.current(),
            completion: spyd_storage::WriteCompletion::ready(),
            owner: None,
        }
    }
    pub(crate) fn wait(self) -> SpydResult<u64> {
        self.completion.wait()?;
        // Local WAL publication follows allocation order. Durability of this
        // LSN therefore proves the complete earlier sequence prefix durable,
        // even when its caller has not been scheduled to acknowledge it yet.
        self.clock
            .durable
            .fetch_max(self.sequence, Ordering::AcqRel);
        if let Some(owner) = self.owner {
            self.clock.prepared.lock().holders.remove(&owner);
        }
        Ok(self.sequence)
    }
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
    ) -> SpydResult<()> {
        self.commit_with_reads(operations, conflict_snapshot, &[])
    }

    pub(crate) fn commit_with_reads(
        &self,
        operations: &[BatchOperation],
        conflict_snapshot: Option<u64>,
        reads: &[Vec<u8>],
    ) -> SpydResult<()> {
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
        extra: impl FnOnce(u64) -> SpydResult<Vec<BatchOperation>>,
    ) -> SpydResult<u64> {
        self.commit_as(operations, conflict_snapshot, reads, extra, None)
    }

    /// Commit on behalf of `owner`, a prepared distributed transaction, or of
    /// nobody. A commit may not touch what another prepared transaction holds;
    /// the owner's own commit releases its footprint in the same critical
    /// section that makes the batch durable.
    pub(crate) fn commit_as(
        &self,
        operations: &[BatchOperation],
        conflict_snapshot: Option<u64>,
        reads: &[Vec<u8>],
        extra: impl FnOnce(u64) -> SpydResult<Vec<BatchOperation>>,
        owner: Option<u64>,
    ) -> SpydResult<u64> {
        self.publish_as(operations, conflict_snapshot, reads, extra, owner)?
            .wait()
    }

    pub(crate) fn publish_with_extra(
        &self,
        operations: &[BatchOperation],
        conflict_snapshot: Option<u64>,
        reads: &[Vec<u8>],
        extra: impl FnOnce(u64) -> SpydResult<Vec<BatchOperation>>,
    ) -> SpydResult<PublishedCommit<'a>> {
        self.publish_as(operations, conflict_snapshot, reads, extra, None)
    }

    pub(crate) fn publish_as(
        &self,
        operations: &[BatchOperation],
        conflict_snapshot: Option<u64>,
        reads: &[Vec<u8>],
        extra: impl FnOnce(u64) -> SpydResult<Vec<BatchOperation>>,
        owner: Option<u64>,
    ) -> SpydResult<PublishedCommit<'a>> {
        // Validation, sequence assignment and memtable publication stay atomic.
        // The durability wait happens after this lock is released.
        let mut next = self.clock.next.lock();
        // Written keys are checked while loading the head they will replace.
        // This avoids a second get and decode on the usual read/modify/write.
        let written: HashSet<&[u8]> = operations.iter().map(operation_key).collect();
        if let Some(snapshot) = conflict_snapshot {
            for key in reads {
                if is_data(key) && !written.contains(key.as_slice()) {
                    self.check_conflict(key, Some(snapshot))?;
                }
            }
        }
        let sequence = *next;
        let commit_time = crate::database::now_micros();
        let mut all = operations.to_vec();
        all.extend(extra(sequence)?);
        {
            let locks = self.clock.prepared.lock();
            if !locks.holders.is_empty() {
                for operation in &all {
                    let key = operation_key(operation);
                    let holder = if is_data(key) {
                        locks.write_holder(key, owner)
                    } else if key.first() == Some(&CATALOG_NAMESPACE) {
                        locks.catalog_holder(owner)
                    } else {
                        None
                    };
                    if let Some(holder) = holder {
                        return Err(prepared_conflict(holder));
                    }
                }
            }
        }
        let mut batch = Vec::with_capacity(all.len() + 1);
        for operation in &all {
            match operation {
                BatchOperation::Delete { key } if is_data(key) => {
                    let (mut versions, history_head) =
                        self.version_state(key, conflict_snapshot)?;
                    self.externalize_large_versions(&mut versions)?;
                    versions.push(Version {
                        sequence,
                        time: commit_time,
                        tombstone: true,
                        value: StoredValue::Inline(Vec::new()),
                    });
                    let (mut history, history_head) =
                        spill_head(self.base, key, &mut versions, history_head)?;
                    batch.push(BatchOperation::Put {
                        key: key.clone(),
                        value: encode_head(&versions, history_head)?,
                    });
                    batch.append(&mut history);
                }
                BatchOperation::Put { key, value } if is_data(key) => {
                    let (mut versions, history_head) =
                        self.version_state(key, conflict_snapshot)?;
                    self.externalize_large_versions(&mut versions)?;
                    versions.push(Version {
                        sequence,
                        time: commit_time,
                        tombstone: false,
                        value: externalize(self.base, value)?,
                    });
                    let (mut history, history_head) =
                        spill_head(self.base, key, &mut versions, history_head)?;
                    batch.push(BatchOperation::Put {
                        key: key.clone(),
                        value: encode_head(&versions, history_head)?,
                    });
                    batch.append(&mut history);
                }
                BatchOperation::Put { key, value } if crate::catalog::is_sequence_key(key) => {
                    let value = merge_sequence(self.base.get(key)?.as_deref(), value)?;
                    batch.push(BatchOperation::Put {
                        key: key.clone(),
                        value,
                    });
                }
                operation => batch.push(operation.clone()),
            }
        }
        batch.push(BatchOperation::Put {
            key: CLOCK_KEY.to_vec(),
            value: sequence.saturating_add(1).to_le_bytes().to_vec(),
        });
        let completion = self.base.write_batch_deferred(&batch)?;
        *next = sequence.saturating_add(1);
        Ok(PublishedCommit {
            clock: self.clock,
            sequence,
            completion,
            owner,
        })
    }

    /// Validate a distributed transaction's footprint, persist its intent,
    /// and lock the footprint, as one step ordered with every commit.
    ///
    /// The footprint is checked against `snapshot` exactly as its commit
    /// would check it, and against every other prepared transaction. Once
    /// this returns, the commit cannot fail on a conflict: nothing else may
    /// commit into the footprint until the transaction is decided.
    pub(crate) fn prepare(
        &self,
        transaction: u64,
        footprint: PreparedFootprint,
        snapshot: u64,
        persist: &[BatchOperation],
    ) -> SpydResult<()> {
        let _next = self.clock.next.lock();
        let mut locks = self.clock.prepared.lock();
        if let Some(existing) = locks.holders.get(&transaction) {
            if *existing == footprint {
                return Ok(());
            }
            return Err(SpydError::InvalidArgument(format!(
                "the distributed transaction {transaction} is already prepared with a different \
                 footprint"
            )));
        }
        if let Some((holder, _)) = locks
            .holders
            .iter()
            .find(|(_, other)| other.overlaps(&footprint))
        {
            return Err(prepared_conflict(*holder));
        }
        for key in footprint.writes.iter().chain(footprint.reads.iter()) {
            if is_data(key) {
                self.check_conflict(key, Some(snapshot))?;
            }
        }
        for (start, end) in &footprint.ranges {
            self.check_range_conflict(start, end.as_deref(), snapshot)?;
        }
        self.base.write_batch(persist)?;
        locks.holders.insert(transaction, footprint);
        Ok(())
    }

    /// Write `operations` (the abort record and the removal of the intent)
    /// and release the footprint of `transaction` in one critical section.
    pub(crate) fn release(
        &self,
        transaction: u64,
        operations: &[BatchOperation],
    ) -> SpydResult<()> {
        let _next = self.clock.next.lock();
        self.base.write_batch(operations)?;
        self.clock.prepared.lock().holders.remove(&transaction);
        Ok(())
    }

    /// Fail if any key in `[start, end)` was committed after `snapshot`: a
    /// scan the transaction made would then see a different set of rows.
    fn check_range_conflict(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
        snapshot: u64,
    ) -> SpydResult<()> {
        let mut next = Some(start.to_vec());
        while let Some(from) = next {
            let batch = self.base.scan_batch(&from, end, 256)?;
            next = batch.resume;
            for (key, raw) in batch.entries {
                if is_data(&key) && latest_sequence(&raw)?.is_some_and(|latest| latest > snapshot) {
                    return Err(QueryError::SerializationConflict(
                        "a range the distributed transaction scanned changed after its snapshot"
                            .to_owned(),
                    )
                    .into());
                }
            }
        }
        Ok(())
    }

    pub(crate) fn check_conflict(&self, key: &[u8], snapshot: Option<u64>) -> SpydResult<()> {
        let Some(snapshot) = snapshot else {
            return Ok(());
        };
        let Some(raw) = self.base.get(key)? else {
            return Ok(());
        };
        check_sequence_conflict(latest_sequence(&raw)?, snapshot)
    }

    /// The inline head and the newest historical sequence for a key.
    fn version_state(&self, key: &[u8], snapshot: Option<u64>) -> SpydResult<(Vec<Version>, u64)> {
        let (versions, history_head) = match self.base.get(key)? {
            Some(raw) if is_head(&raw) => {
                let head = decode_head(&raw)?;
                (head.versions, head.history_head)
            }
            Some(raw) if raw.starts_with(MAGIC) => (versions(&raw), 0),
            Some(raw) => (
                vec![Version {
                    sequence: 0,
                    time: 0,
                    tombstone: false,
                    value: StoredValue::Inline(raw),
                }],
                0,
            ),
            None => (Vec::new(), 0),
        };
        if let Some(snapshot) = snapshot {
            check_sequence_conflict(
                versions.iter().map(|version| version.sequence).max(),
                snapshot,
            )?;
        }
        Ok((versions, history_head))
    }

    fn externalize_large_versions(&self, versions: &mut [Version]) -> SpydResult<()> {
        for version in versions {
            if let StoredValue::Inline(bytes) = &version.value
                && bytes.len() > INLINE_VALUE_BYTES
            {
                let bytes = bytes.clone();
                version.value = externalize(self.base, &bytes)?;
            }
        }
        Ok(())
    }

    fn raw_visible(&self, key: &[u8], raw: &[u8]) -> SpydResult<Option<Vec<u8>>> {
        if is_head(raw) {
            let head = decode_head(raw)?;
            if let Some(version) = head
                .versions
                .iter()
                .filter(|version| version.sequence <= self.snapshot)
                .max_by_key(|version| version.sequence)
            {
                if version.tombstone {
                    return Ok(None);
                }
                return resolve_value(self.base, &version.value).map(Some);
            }
            return self.history_visible(key, head.history_head);
        }
        if raw.starts_with(MAGIC) {
            return Ok(visible(raw, self.snapshot));
        }
        // A value written before versioning is visible everywhere.
        Ok(Some(raw.to_vec()))
    }

    fn history_visible(&self, key: &[u8], mut sequence: u64) -> SpydResult<Option<Vec<u8>>> {
        let digest = key_hash(key);
        let mut highest = u64::MAX;
        while sequence != 0 {
            if sequence >= highest {
                return Err(corrupt("the version history chain contains a cycle"));
            }
            let raw = self
                .base
                .get(&history_key(&digest, sequence))?
                .ok_or_else(|| corrupt("a version history entry is missing"))?;
            let entry = decode_history(&raw)?;
            if sequence <= self.snapshot {
                if entry.tombstone {
                    return Ok(None);
                }
                return resolve_value(self.base, &entry.value).map(Some);
            }
            highest = sequence;
            sequence = entry.previous;
        }
        Ok(None)
    }
}

impl Store for VersionedStore<'_> {
    fn scan_keys_batch(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
        limit: usize,
    ) -> SpydResult<spyd_storage::ScanKeysBatch> {
        // Segment and statistics keys are immutable and are removed only by
        // the collector under the backup write lock, so the raw key stream is
        // the same key set without paying to copy segment payloads.
        self.base.scan_keys_batch(start, end, limit)
    }

    fn get(&self, key: &[u8]) -> SpydResult<Option<Vec<u8>>> {
        let Some(raw) = self.base.get(key)? else {
            return Ok(None);
        };
        if is_data(key) {
            self.raw_visible(key, &raw)
        } else {
            Ok(Some(raw))
        }
    }

    fn scan_batch(&self, start: &[u8], end: Option<&[u8]>, limit: usize) -> SpydResult<ScanBatch> {
        let batch = self.base.scan_batch(start, end, limit)?;
        let mut entries = Vec::with_capacity(batch.entries.len());
        for (key, raw) in batch.entries {
            if is_data(&key) {
                if let Some(value) = self.raw_visible(&key, &raw)? {
                    entries.push((key, value));
                }
            } else {
                entries.push((key, raw));
            }
        }
        Ok(ScanBatch {
            entries,
            resume: batch.resume,
        })
    }

    fn write_batch(&self, operations: &[BatchOperation]) -> SpydResult<()> {
        self.commit(operations, None)
    }
}

fn is_data(key: &[u8]) -> bool {
    key.first() == Some(&DATA_NAMESPACE)
}

fn check_sequence_conflict(latest: Option<u64>, snapshot: u64) -> SpydResult<()> {
    if latest.is_some_and(|latest| latest > snapshot) {
        return Err(QueryError::SerializationConflict(format!(
            "the transaction touched a key that was committed after its snapshot \
                 ({latest:?} > {snapshot})"
        ))
        .into());
    }
    Ok(())
}

fn operation_key(operation: &BatchOperation) -> &[u8] {
    match operation {
        BatchOperation::Put { key, .. } | BatchOperation::Delete { key } => key,
    }
}

fn prepared_conflict(holder: u64) -> SpydError {
    QueryError::SerializationConflict(format!(
        "the write touches data held by the prepared distributed transaction {holder}; retry \
         after it is decided"
    ))
    .into()
}

/// A read view for point-in-time restore. Unlike [`VersionedStore`], it can
/// follow the out-of-line history of any key, not just the key it is reading.
pub(crate) struct VersionReader<'a> {
    base: &'a dyn Store,
}

impl<'a> VersionReader<'a> {
    pub(crate) fn new(base: &'a dyn Store) -> Self {
        VersionReader { base }
    }

    fn state(&self, raw: &[u8]) -> SpydResult<Option<(Vec<Version>, u64)>> {
        if is_head(raw) {
            let head = decode_head(raw)?;
            Ok(Some((head.versions, head.history_head)))
        } else if raw.starts_with(MAGIC) {
            Ok(Some((versions(raw), 0)))
        } else {
            Ok(None)
        }
    }

    fn history_chain(&self, key: &[u8], mut sequence: u64) -> SpydResult<Vec<(u64, HistoryEntry)>> {
        let digest = key_hash(key);
        let mut highest = u64::MAX;
        let mut chain = Vec::new();
        while sequence != 0 {
            if sequence >= highest {
                return Err(corrupt("the version history chain contains a cycle"));
            }
            let raw = self
                .base
                .get(&history_key(&digest, sequence))?
                .ok_or_else(|| corrupt("a version history entry is missing"))?;
            let entry = decode_history(&raw)?;
            chain.push((sequence, entry));
            highest = sequence;
            sequence = chain.last().expect("the entry was pushed").1.previous;
        }
        Ok(chain)
    }

    /// Metadata of the newest committed value without resolving its chunks.
    /// Legacy unversioned values have an unknown age (zero).
    pub(crate) fn latest_metadata(&self, raw: &[u8]) -> SpydResult<(i64, u64)> {
        let Some((versions, _)) = self.state(raw)? else {
            return Ok((0, raw.len() as u64));
        };
        let version = versions
            .iter()
            .max_by_key(|version| version.sequence)
            .ok_or_else(|| corrupt("a version head has no current version"))?;
        let length = match &version.value {
            StoredValue::Inline(bytes) => bytes.len() as u64,
            StoredValue::Chunked(reference) => reference.length,
        };
        Ok((version.time, length))
    }

    pub(crate) fn visible_at_sequence(
        &self,
        key: &[u8],
        raw: &[u8],
        sequence: u64,
    ) -> SpydResult<Option<Vec<u8>>> {
        let Some((versions, history_head)) = self.state(raw)? else {
            return Ok(Some(raw.to_vec()));
        };
        if let Some(version) = versions
            .iter()
            .filter(|version| version.sequence <= sequence)
            .max_by_key(|version| version.sequence)
        {
            if version.tombstone {
                return Ok(None);
            }
            return resolve_value(self.base, &version.value).map(Some);
        }
        let digest = key_hash(key);
        let mut history_sequence = history_head;
        let mut highest = u64::MAX;
        while history_sequence != 0 {
            if history_sequence >= highest {
                return Err(corrupt("the version history chain contains a cycle"));
            }
            let raw = self
                .base
                .get(&history_key(&digest, history_sequence))?
                .ok_or_else(|| corrupt("a version history entry is missing"))?;
            let entry = decode_history(&raw)?;
            if history_sequence <= sequence {
                if entry.tombstone {
                    return Ok(None);
                }
                return resolve_value(self.base, &entry.value).map(Some);
            }
            highest = history_sequence;
            history_sequence = entry.previous;
        }
        Ok(None)
    }

    pub(crate) fn visible_at_time(
        &self,
        key: &[u8],
        raw: &[u8],
        timestamp: i64,
    ) -> SpydResult<Option<Vec<u8>>> {
        let Some((versions, history_head)) = self.state(raw)? else {
            return Ok(Some(raw.to_vec()));
        };
        let mut best: Option<Version> = None;
        for version in &versions {
            if version.time <= timestamp
                && best
                    .as_ref()
                    .is_none_or(|best| version.sequence > best.sequence)
            {
                best = Some(version.clone());
            }
        }
        for (sequence, entry) in self.history_chain(key, history_head)? {
            if entry.time <= timestamp && best.as_ref().is_none_or(|best| sequence > best.sequence)
            {
                best = Some(Version {
                    sequence,
                    time: entry.time,
                    tombstone: entry.tombstone,
                    value: entry.value,
                });
            }
        }
        Ok(best.and_then(|version| {
            if version.tombstone {
                None
            } else {
                resolve_value(self.base, &version.value).ok()
            }
        }))
    }

    pub(crate) fn sequence_at_time(
        &self,
        key: &[u8],
        raw: &[u8],
        timestamp: i64,
    ) -> SpydResult<u64> {
        let Some((versions, history_head)) = self.state(raw)? else {
            return Ok(0);
        };
        let mut best = versions
            .iter()
            .filter(|version| version.time <= timestamp)
            .map(|version| version.sequence)
            .max()
            .unwrap_or(0);
        for (sequence, entry) in self.history_chain(key, history_head)? {
            if entry.time <= timestamp {
                best = best.max(sequence);
            }
        }
        Ok(best)
    }
}

/// Keep an auto-increment counter monotonic.
///
/// A write reserves a block of identifiers and stores the ceiling of that
/// block. Two writers may reserve from the same base, and the commit that
/// carries the smaller ceiling can arrive last. Taking the larger of the
/// stored and the proposed ceiling keeps an identifier that was already
/// handed out from being handed out again after a restart.
fn merge_sequence(existing: Option<&[u8]>, value: &[u8]) -> SpydResult<Vec<u8>> {
    let proposed = sequence_value(value)?;
    let current = match existing {
        Some(bytes) => sequence_value(bytes)?,
        None => return Ok(proposed.to_le_bytes().to_vec()),
    };
    Ok(current.max(proposed).to_le_bytes().to_vec())
}

fn sequence_value(bytes: &[u8]) -> SpydResult<u64> {
    let bytes: [u8; 8] = bytes
        .try_into()
        .map_err(|_| SpydError::Corruption("an auto-increment counter is damaged".to_owned()))?;
    Ok(u64::from_le_bytes(bytes))
}

fn latest_sequence(raw: &[u8]) -> SpydResult<Option<u64>> {
    if is_head(raw) {
        return Ok(decode_head(raw)?
            .versions
            .last()
            .map(|version| version.sequence));
    }
    if raw.starts_with(MAGIC) {
        return Ok(versions(raw).last().map(|version| version.sequence));
    }
    Ok(Some(0))
}

fn versions(raw: &[u8]) -> Vec<Version> {
    if !raw.starts_with(MAGIC) {
        return vec![Version {
            sequence: 0,
            time: 0,
            tombstone: false,
            value: StoredValue::Inline(raw.to_vec()),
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
            value: StoredValue::Inline(value),
        });
    }
    versions
}

/// Drop versions that no snapshot at or below `horizon` can need, while
/// keeping the newest such version and every newer version.
pub(crate) fn collect(raw: &[u8], horizon: u64) -> SpydResult<Option<Vec<u8>>> {
    if is_head(raw) {
        let head = decode_head(raw)?;
        let kept = keep_versions(&head.versions, horizon);
        if kept.len() == head.versions.len() {
            return Ok(None);
        }
        return Ok(Some(encode_head(&kept, head.history_head)?));
    }
    if !raw.starts_with(MAGIC) {
        return Ok(None);
    }
    let all = versions(raw);
    if all.is_empty() {
        return Ok(None);
    }
    let kept = keep_versions(&all, horizon);
    if kept.len() == all.len() {
        return Ok(None);
    }
    Ok(Some(encode(&kept)?))
}

fn keep_versions(all: &[Version], horizon: u64) -> Vec<Version> {
    let newest_old = all
        .iter()
        .filter(|version| version.sequence <= horizon)
        .max_by_key(|version| version.sequence)
        .map(|version| version.sequence);
    all.iter()
        .filter(|version| version.sequence >= horizon || Some(version.sequence) == newest_old)
        .cloned()
        .collect()
}

/// Collect immutable history with bounded scan/write batches. The caller
/// excludes writers and snapshots below `horizon` (the database backup guard).
/// New heads record their owner key so history already covered by an inline
/// floor version can be unlinked and completely reclaimed. Legacy histories
/// without owner metadata conservatively retain the newest entry below floor.
pub(crate) fn collect_history(base: &dyn Store, horizon: u64) -> SpydResult<u64> {
    struct Pending<'a> {
        base: &'a dyn Store,
        operations: Vec<BatchOperation>,
        size: usize,
    }
    impl Pending<'_> {
        fn flush(&mut self) -> SpydResult<()> {
            if !self.operations.is_empty() {
                self.base.write_batch(&self.operations)?;
                self.operations.clear();
                self.size = 4;
            }
            Ok(())
        }
        fn push(&mut self, operation: BatchOperation) -> SpydResult<()> {
            let encoded = operation.encoded_len();
            if self.size + encoded > spyd_storage::MAX_BATCH_PAYLOAD / 2 {
                self.flush()?;
            }
            self.size += encoded;
            self.operations.push(operation);
            Ok(())
        }
        fn cut(&mut self, key: &[u8]) -> SpydResult<()> {
            let raw = self
                .base
                .get(key)?
                .ok_or_else(|| corrupt("a history entry is missing"))?;
            let entry = decode_history(&raw)?;
            if entry.previous != 0 {
                let version = Version {
                    sequence: history_sequence(key).expect("history key"),
                    time: entry.time,
                    tombstone: entry.tombstone,
                    value: entry.value,
                };
                self.push(BatchOperation::Put {
                    key: key.to_vec(),
                    value: encode_history(&version, 0)?,
                })?;
            }
            Ok(())
        }
    }
    // The newest entry in the current bounded run remains in the chain.
    // Queue its predecessor-link cut ahead of every deletion. WAL replay
    // therefore cannot leave a retained entry pointing to a removed record.
    fn discard_older(pending: &mut Pending<'_>, run: &mut Vec<Vec<u8>>) -> SpydResult<u64> {
        let Some(newest) = run.pop() else {
            return Ok(0);
        };
        let count = run.len() as u64;
        if count != 0 {
            pending.cut(&newest)?;
            for key in run.drain(..) {
                pending.push(BatchOperation::Delete { key })?;
            }
        }
        run.push(newest);
        Ok(count)
    }
    let (start, end) = history_range();
    let mut next = start;
    let mut current = None;
    let mut covered = false;
    let mut run = Vec::new();
    let mut pending = Pending {
        base,
        operations: Vec::new(),
        size: 4,
    };
    let mut changed = 0u64;
    loop {
        let batch = base.scan_keys_batch(&next, Some(&end), 256)?;
        for key in batch.keys {
            let Some(sequence) = history_sequence(&key) else {
                continue;
            };
            let hash: [u8; 32] = key[2..34]
                .try_into()
                .map_err(|_| corrupt("damaged history key"))?;
            if current != Some(hash) {
                changed += discard_older(&mut pending, &mut run)?;
                run.clear();
                current = Some(hash);
                covered = false;
                if let Some(owner) = base.get(&history_owner_key(&hash))? {
                    if key_hash(&owner) != hash {
                        return Err(corrupt("damaged history owner"));
                    }
                    if let Some(raw) = base.get(&owner)?
                        && is_head(&raw)
                    {
                        let head = decode_head(&raw)?;
                        covered = head.versions.iter().any(|v| v.sequence <= horizon);
                        if covered && head.history_head != 0 {
                            pending.push(BatchOperation::Put {
                                key: owner,
                                value: encode_head(&head.versions, 0)?,
                            })?;
                        }
                    }
                }
            }
            if sequence < horizon {
                if covered {
                    pending.push(BatchOperation::Delete { key })?;
                    changed += 1;
                } else {
                    run.push(key);
                }
            }
        }
        changed += discard_older(&mut pending, &mut run)?;
        pending.flush()?;
        match batch.resume {
            Some(resume) => next = resume,
            None => break,
        }
    }
    Ok(changed)
}

/// Store a materialised large value as one sequence-zero version head. A
/// point-in-time restore uses this when the visible value is too large for one
/// storage entry; small values stay in their plain legacy form.
pub(crate) fn single_version(base: &dyn Store, value: &[u8]) -> SpydResult<Option<Vec<u8>>> {
    if value.len() <= INLINE_VALUE_BYTES {
        return Ok(None);
    }
    let stored = externalize(base, value)?;
    let version = Version {
        sequence: 0,
        time: 0,
        tombstone: false,
        value: stored,
    };
    Ok(Some(encode_head(&[version], 0)?))
}

/// Delete every unreferenced chunk group. Call after the head and history
/// collections, with the backup write guard held, so the retained versions
/// are the complete mark set.
pub(crate) fn collect_values(base: &dyn Store) -> SpydResult<u64> {
    let mut live: HashSet<[u8; 32]> = HashSet::new();
    let data_start = vec![DATA_NAMESPACE];
    let data_end = vec![DATA_NAMESPACE.saturating_add(1)];
    let mut resume = None;
    loop {
        let batch = base.scan_batch(
            resume.as_deref().unwrap_or(&data_start),
            Some(&data_end),
            512,
        )?;
        for (_, raw) in batch.entries {
            if !is_head(&raw) {
                continue;
            }
            for version in decode_head(&raw)?.versions {
                if let StoredValue::Chunked(chunk) = version.value {
                    live.insert(chunk.hash);
                }
            }
        }
        match batch.resume {
            Some(next) => resume = Some(next),
            None => break,
        }
    }
    let (history_start, history_end) = history_range();
    let mut resume = None;
    loop {
        let batch = base.scan_batch(
            resume.as_deref().unwrap_or(&history_start),
            Some(&history_end),
            512,
        )?;
        for (_, raw) in batch.entries {
            if let StoredValue::Chunked(chunk) = decode_history(&raw)?.value {
                live.insert(chunk.hash);
            }
        }
        match batch.resume {
            Some(next) => resume = Some(next),
            None => break,
        }
    }

    let (value_start, value_end) = value_range();
    let mut resume = None;
    let mut current: Option<[u8; 32]> = None;
    let mut deletes = Vec::new();
    let mut removed = 0u64;
    loop {
        let batch = base.scan_batch(
            resume.as_deref().unwrap_or(&value_start),
            Some(&value_end),
            512,
        )?;
        for (key, _) in batch.entries {
            let Some(hash) = value_hash(&key) else {
                continue;
            };
            if current != Some(hash) {
                current = Some(hash);
            }
            if !live.contains(&hash) {
                deletes.push(BatchOperation::Delete { key });
                removed = removed.saturating_add(1);
            }
        }
        if deletes.len() >= 512 {
            base.write_batch(&deletes)?;
            deletes.clear();
        }
        match batch.resume {
            Some(next) => resume = Some(next),
            None => break,
        }
    }
    if !deletes.is_empty() {
        base.write_batch(&deletes)?;
    }
    Ok(removed)
}

/// Delete every history entry. A restored database materialises the visible
/// values, so its copied history is no longer reachable.
pub(crate) fn delete_history(base: &dyn Store) -> SpydResult<u64> {
    let (start, end) = history_range();
    let mut resume = None;
    let mut deleted = 0u64;
    loop {
        let batch = base.scan_batch(resume.as_deref().unwrap_or(&start), Some(&end), 512)?;
        let operations: Vec<BatchOperation> = batch
            .entries
            .into_iter()
            .map(|(key, _)| BatchOperation::Delete { key })
            .collect();
        deleted = deleted.saturating_add(operations.len() as u64);
        if !operations.is_empty() {
            base.write_batch(&operations)?;
        }
        match batch.resume {
            Some(next) => resume = Some(next),
            None => break,
        }
    }
    Ok(deleted)
}

/// Number of versions still stored under a raw data value.
#[cfg(test)]
pub(crate) fn version_count(raw: &[u8]) -> usize {
    if is_head(raw) {
        return decode_head(raw)
            .map(|head| head.versions.len())
            .unwrap_or(0);
    }
    versions(raw).len()
}

fn visible(raw: &[u8], snapshot: u64) -> Option<Vec<u8>> {
    if is_head(raw) {
        return decode_head(raw).ok().and_then(|head| {
            head.versions
                .into_iter()
                .filter(|version| version.sequence <= snapshot)
                .max_by_key(|version| version.sequence)
                .and_then(|version| match version.value {
                    _ if version.tombstone => None,
                    StoredValue::Inline(bytes) => Some(bytes),
                    StoredValue::Chunked(_) => None,
                })
        });
    }
    versions(raw)
        .into_iter()
        .filter(|version| version.sequence <= snapshot)
        .max_by_key(|version| version.sequence)
        .and_then(|version| match version.value {
            _ if version.tombstone => None,
            StoredValue::Inline(bytes) => Some(bytes),
            StoredValue::Chunked(_) => None,
        })
}

/// The key that stores the durable commit clock.
pub(crate) fn clock_key() -> Vec<u8> {
    CLOCK_KEY.to_vec()
}

/// The key that stores the earliest sequence a restore may request.
pub(crate) fn floor_key() -> Vec<u8> {
    FLOOR_KEY.to_vec()
}

fn encode(versions: &[Version]) -> SpydResult<Vec<u8>> {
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
        match &version.value {
            StoredValue::Inline(bytes) => {
                out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
                out.extend_from_slice(bytes);
            }
            StoredValue::Chunked(_) => {
                return Err(SpydError::Internal(
                    "a chunked value reached the legacy version encoder".to_owned(),
                ));
            }
        }
    }
    if out.len() > spyd_storage::MAX_ENTRY_PAYLOAD {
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
    use std::collections::BTreeMap;

    #[derive(Default)]
    pub(super) struct Memory {
        map: Mutex<BTreeMap<Vec<u8>, Vec<u8>>>,
    }

    impl Store for Memory {
        fn get(&self, key: &[u8]) -> SpydResult<Option<Vec<u8>>> {
            Ok(self.map.lock().get(key).cloned())
        }

        fn scan_batch(
            &self,
            start: &[u8],
            end: Option<&[u8]>,
            limit: usize,
        ) -> SpydResult<ScanBatch> {
            let limit = limit.max(1);
            let map = self.map.lock();
            let mut entries = Vec::with_capacity(limit.min(64));
            for (key, value) in map
                .range(start.to_vec()..)
                .take_while(|(key, _)| end.is_none_or(|end| key.as_slice() < end))
            {
                if entries.len() == limit {
                    return Ok(ScanBatch {
                        entries,
                        resume: Some(key.clone()),
                    });
                }
                entries.push((key.clone(), value.clone()));
            }
            Ok(ScanBatch {
                entries,
                resume: None,
            })
        }

        fn write_batch(&self, operations: &[BatchOperation]) -> SpydResult<()> {
            let mut map = self.map.lock();
            for operation in operations {
                match operation {
                    BatchOperation::Put { key, value } => {
                        map.insert(key.clone(), value.clone());
                    }
                    BatchOperation::Delete { key } => {
                        map.remove(key);
                    }
                }
            }
            Ok(())
        }
    }

    fn data_key() -> Vec<u8> {
        vec![DATA_NAMESPACE, 7]
    }

    fn write(view: &VersionedStore<'_>, value: &str) {
        write_value(view, value.as_bytes());
    }

    fn write_value(view: &VersionedStore<'_>, value: &[u8]) {
        view.commit(
            &[BatchOperation::Put {
                key: data_key(),
                value: value.to_vec(),
            }],
            None,
        )
        .unwrap();
    }

    fn value_entries(store: &Memory) -> usize {
        let (start, end) = value_range();
        store
            .scan_batch(&start, Some(&end), 100_000)
            .unwrap()
            .entries
            .len()
    }

    #[test]
    fn a_newer_format_marker_is_refused() {
        let store = Memory::default();
        prepare_format(&store).unwrap();
        assert_eq!(
            store.get(FORMAT_KEY).unwrap(),
            Some(FORMAT_VERSION.to_le_bytes().to_vec())
        );
        store
            .write_batch(&[BatchOperation::Put {
                key: FORMAT_KEY.to_vec(),
                value: (FORMAT_VERSION + 1).to_le_bytes().to_vec(),
            }])
            .unwrap();
        let error = prepare_format(&store).unwrap_err();
        assert!(error.to_string().contains("on-disk format"), "{error}");
    }

    #[test]
    fn checkpoints_select_a_time_retention_floor() {
        let store = Memory::default();
        record_checkpoint(&store, 1, 100).unwrap();
        record_checkpoint(&store, 2, 200).unwrap();
        record_checkpoint(&store, 3, 300).unwrap();
        assert_eq!(
            latest_checkpoint_at_time(&store, 250).unwrap(),
            Some((2, 200))
        );
        assert_eq!(latest_checkpoint_at_time(&store, 50).unwrap(), None);
        assert_eq!(collect_checkpoints(&store, 2).unwrap(), 1);
        assert_eq!(
            latest_checkpoint_at_time(&store, 300).unwrap(),
            Some((3, 300))
        );
    }

    #[test]
    fn large_values_are_chunked_and_reclaimed() {
        let store = Memory::default();
        let clock = CommitClock::load(&store).unwrap();
        let first = vec![1u8; 20_000];
        let second = vec![2u8; 20_000];
        let expected_chunks = first.len().div_ceil(CHUNK_BYTES);
        write_value(
            &VersionedStore::new(&store, &clock, clock.current()),
            &first,
        );
        write_value(
            &VersionedStore::new(&store, &clock, clock.current()),
            &second,
        );
        let key = data_key();
        let raw = store.get(&key).unwrap().unwrap();
        assert!(is_head(&raw));
        let head = decode_head(&raw).unwrap();
        assert!(matches!(
            head.versions.last().expect("a version").value,
            StoredValue::Chunked(ref chunk) if chunk.chunk_size == CHUNK_BYTES as u32
        ));
        assert_eq!(
            VersionedStore::new(&store, &clock, 1)
                .get(&key)
                .unwrap()
                .unwrap(),
            first
        );
        assert_eq!(
            VersionedStore::new(&store, &clock, clock.current())
                .get(&key)
                .unwrap()
                .unwrap(),
            second
        );
        assert!(value_entries(&store) >= expected_chunks * 2);

        let collected = collect(&raw, clock.current()).unwrap().unwrap_or(raw);
        store
            .write_batch(&[BatchOperation::Put {
                key: key.clone(),
                value: collected,
            }])
            .unwrap();
        collect_history(&store, clock.current()).unwrap();
        let removed = collect_values(&store).unwrap();
        assert_eq!(removed, expected_chunks as u64);
        assert_eq!(value_entries(&store), expected_chunks);
        assert_eq!(
            VersionedStore::new(&store, &clock, clock.current())
                .get(&key)
                .unwrap()
                .unwrap(),
            second
        );
    }

    #[test]
    fn multi_mb_value_range_scan_uses_8k_chunks_and_verifies_hash() {
        let store = Memory::default();
        let clock = CommitClock::load(&store).unwrap();
        let payload: Vec<u8> = (0..(4 * 1024 * 1024 + 17))
            .map(|i| ((i * 31 + 7) & 0xFF) as u8)
            .collect();
        write_value(
            &VersionedStore::new(&store, &clock, clock.current()),
            &payload,
        );
        let key = data_key();
        let raw = store.get(&key).unwrap().unwrap();
        let head = decode_head(&raw).unwrap();
        let expected_chunks = payload.len().div_ceil(CHUNK_BYTES);
        match &head.versions[0].value {
            StoredValue::Chunked(chunk) => {
                assert_eq!(chunk.chunk_size, CHUNK_BYTES as u32);
                assert_eq!(chunk.chunks as usize, expected_chunks);
                assert!(expected_chunks > 256, "spans multiple scan_batch pages");
            }
            other => panic!("expected chunked value, got {other:?}"),
        }
        assert_eq!(value_entries(&store), expected_chunks);
        assert_eq!(
            VersionedStore::new(&store, &clock, clock.current())
                .get(&key)
                .unwrap()
                .unwrap(),
            payload
        );
    }

    #[test]
    fn legacy_4k_chunks_resolve_via_range_scan_without_collision() {
        let store = Memory::default();
        let payload: Vec<u8> = (0..20_000).map(|i| (i % 251) as u8).collect();
        let hash: [u8; 32] = Sha256::digest(&payload).into();
        let legacy_chunks: Vec<BatchOperation> = payload
            .chunks(LEGACY_CHUNK_BYTES)
            .enumerate()
            .map(|(idx, part)| BatchOperation::Put {
                key: chunk_key(VALUE_MARKER, &hash, idx as u32),
                value: part.to_vec(),
            })
            .collect();
        store.write_batch(&legacy_chunks).unwrap();

        let legacy_ref = StoredValue::Chunked(ChunkRef {
            hash,
            length: payload.len() as u64,
            chunk_size: LEGACY_CHUNK_BYTES as u32,
            chunks: 5,
        });
        // Writing the identical payload under the 8 KiB chunk format must not overwrite legacy 4 KiB chunks.
        let modern_ref = externalize(&store, &payload).unwrap();
        assert_eq!(resolve_value(&store, &legacy_ref).unwrap(), payload);
        assert_eq!(resolve_value(&store, &modern_ref).unwrap(), payload);
    }

    #[test]
    fn corrupt_chunk_sets_and_bounds_fail_closed() {
        let store = Memory::default();
        let clock = CommitClock::load(&store).unwrap();
        let payload = vec![9u8; 25_000];
        write_value(
            &VersionedStore::new(&store, &clock, clock.current()),
            &payload,
        );
        let key = data_key();
        let hash: [u8; 32] = Sha256::digest(&payload).into();

        // Tamper byte in middle chunk -> hash mismatch.
        let mut tampered = chunk_key(VALUE_MARKER_8K, &hash, 1);
        let mut middle = store.get(&tampered).unwrap().unwrap();
        middle[0] ^= 0xFF;
        store
            .write_batch(&[BatchOperation::Put {
                key: tampered.clone(),
                value: middle.clone(),
            }])
            .unwrap();
        let err = VersionedStore::new(&store, &clock, clock.current())
            .get(&key)
            .unwrap_err();
        assert!(err.to_string().contains("hash"), "{err}");

        // Restore byte, then inject unexpected trailing chunk -> rejected.
        middle[0] ^= 0xFF;
        store
            .write_batch(&[
                BatchOperation::Put {
                    key: std::mem::take(&mut tampered),
                    value: middle,
                },
                BatchOperation::Put {
                    key: chunk_key(VALUE_MARKER_8K, &hash, 99),
                    value: vec![1, 2, 3],
                },
            ])
            .unwrap();
        let err = VersionedStore::new(&store, &clock, clock.current())
            .get(&key)
            .unwrap_err();
        assert!(err.to_string().contains("chunk"), "{err}");

        // Invalid oversized ChunkRef bounds fail closed before scanning.
        let invalid = StoredValue::Chunked(ChunkRef {
            hash,
            length: (MAX_CHUNKED_VALUE as u64) + 1,
            chunk_size: CHUNK_BYTES as u32,
            chunks: 9000,
        });
        assert!(resolve_value(&store, &invalid).is_err());
    }

    #[test]
    fn a_missing_chunk_is_corruption() {
        let store = Memory::default();
        let clock = CommitClock::load(&store).unwrap();
        write_value(
            &VersionedStore::new(&store, &clock, clock.current()),
            &vec![9u8; 20_000],
        );
        let key = data_key();
        let (start, end) = value_range();
        let entries = store.scan_batch(&start, Some(&end), 10).unwrap().entries;
        assert!(!entries.is_empty());
        store
            .write_batch(&[BatchOperation::Delete {
                key: entries[0].0.clone(),
            }])
            .unwrap();
        let error = VersionedStore::new(&store, &clock, clock.current())
            .get(&key)
            .unwrap_err();
        assert!(error.to_string().contains("chunk"), "{error}");
    }

    #[test]
    fn more_than_head_versions_use_out_of_line_history() {
        let store = Memory::default();
        let clock = CommitClock::load(&store).unwrap();
        for index in 1..=40 {
            let view = VersionedStore::new(&store, &clock, clock.current());
            write(&view, &format!("v{index}"));
        }
        let key = data_key();
        let latest = VersionedStore::new(&store, &clock, clock.current())
            .get(&key)
            .unwrap()
            .unwrap();
        assert_eq!(latest, b"v40");
        let old = VersionedStore::new(&store, &clock, 5)
            .get(&key)
            .unwrap()
            .unwrap();
        assert_eq!(old, b"v5");
        assert_eq!(
            VersionedStore::new(&store, &clock, 0).get(&key).unwrap(),
            None
        );
        let raw = store.get(&key).unwrap().unwrap();
        let reader = VersionReader::new(&store);
        assert_eq!(
            reader.visible_at_sequence(&key, &raw, 24).unwrap(),
            Some(b"v24".to_vec())
        );
    }

    #[test]
    fn more_than_one_thousand_updates_do_not_fail() {
        let store = Memory::default();
        let clock = CommitClock::load(&store).unwrap();
        for index in 1..=1_100 {
            let view = VersionedStore::new(&store, &clock, clock.current());
            write(&view, &format!("v{index}"));
        }
        let key = data_key();
        assert_eq!(
            VersionedStore::new(&store, &clock, clock.current())
                .get(&key)
                .unwrap()
                .unwrap(),
            b"v1100"
        );
        assert_eq!(
            VersionedStore::new(&store, &clock, 1)
                .get(&key)
                .unwrap()
                .unwrap(),
            b"v1"
        );
        let view = VersionedStore::new(&store, &clock, clock.current());
        view.commit(&[BatchOperation::Delete { key: key.clone() }], None)
            .unwrap();
        assert_eq!(
            VersionedStore::new(&store, &clock, clock.current())
                .get(&key)
                .unwrap(),
            None
        );
        assert_eq!(
            VersionedStore::new(&store, &clock, 1_100)
                .get(&key)
                .unwrap()
                .unwrap(),
            b"v1100"
        );
    }

    #[test]
    fn history_collection_keeps_the_newest_version_at_the_floor() {
        let store = Memory::default();
        let clock = CommitClock::load(&store).unwrap();
        for index in 1..=40 {
            let view = VersionedStore::new(&store, &clock, clock.current());
            write(&view, &format!("v{index}"));
        }
        let key = data_key();
        let raw = store.get(&key).unwrap().unwrap();
        let collected = collect(&raw, 30).unwrap().unwrap_or(raw);
        store
            .write_batch(&[BatchOperation::Put {
                key: key.clone(),
                value: collected,
            }])
            .unwrap();
        let removed = collect_history(&store, 30).unwrap();
        assert_eq!(removed, 28);
        let raw = store.get(&key).unwrap().unwrap();
        let reader = VersionReader::new(&store);
        assert_eq!(
            reader.visible_at_sequence(&key, &raw, 30).unwrap(),
            Some(b"v30".to_vec())
        );
        assert_eq!(
            reader.visible_at_sequence(&key, &raw, 29).unwrap(),
            Some(b"v29".to_vec())
        );
        assert_eq!(reader.visible_at_sequence(&key, &raw, 28).unwrap(), None);
    }

    #[test]
    fn a_legacy_chain_is_converted_to_out_of_line_history() {
        let store = Memory::default();
        let key = data_key();
        let legacy: Vec<Version> = (1..=40)
            .map(|sequence| Version {
                sequence,
                time: sequence as i64,
                tombstone: false,
                value: StoredValue::Inline(format!("v{sequence}").into_bytes()),
            })
            .collect();
        store
            .write_batch(&[
                BatchOperation::Put {
                    key: key.clone(),
                    value: encode(&legacy).unwrap(),
                },
                BatchOperation::Put {
                    key: CLOCK_KEY.to_vec(),
                    value: 41u64.to_le_bytes().to_vec(),
                },
            ])
            .unwrap();
        let clock = CommitClock::load(&store).unwrap();
        let view = VersionedStore::new(&store, &clock, clock.current());
        write(&view, "v41");
        let raw = store.get(&key).unwrap().unwrap();
        assert!(raw.starts_with(HEAD_MAGIC));
        assert_eq!(version_count(&raw), HEAD_VERSIONS);
        let reader = VersionReader::new(&store);
        assert_eq!(
            reader.visible_at_sequence(&key, &raw, 5).unwrap(),
            Some(b"v5".to_vec())
        );
        assert_eq!(
            reader.visible_at_sequence(&key, &raw, 41).unwrap(),
            Some(b"v41".to_vec())
        );
    }

    #[test]
    fn a_prepared_restore_reads_history_and_time() {
        let store = Memory::default();
        let clock = CommitClock::load(&store).unwrap();
        for index in 1..=40 {
            let view = VersionedStore::new(&store, &clock, clock.current());
            write(&view, &format!("v{index}"));
        }
        let key = data_key();
        let raw = store.get(&key).unwrap().unwrap();
        let reader = VersionReader::new(&store);
        assert_eq!(
            reader.visible_at_time(&key, &raw, i64::MAX).unwrap(),
            Some(b"v40".to_vec())
        );
        assert_eq!(reader.sequence_at_time(&key, &raw, i64::MAX).unwrap(), 40);
    }

    #[test]
    fn collection_keeps_the_newest_old_version_and_every_newer_one() {
        let raw = encode(&[
            Version {
                sequence: 1,
                time: 10,
                tombstone: false,
                value: StoredValue::Inline(b"one".to_vec()),
            },
            Version {
                sequence: 2,
                time: 20,
                tombstone: false,
                value: StoredValue::Inline(b"two".to_vec()),
            },
            Version {
                sequence: 3,
                time: 30,
                tombstone: false,
                value: StoredValue::Inline(b"three".to_vec()),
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

    #[test]
    fn a_sequence_ceiling_never_moves_backwards() {
        let stored = 3072u64.to_le_bytes();
        let proposed = 2048u64.to_le_bytes();
        let merged = merge_sequence(Some(&stored), &proposed).unwrap();
        assert_eq!(
            u64::from_le_bytes(merged.as_slice().try_into().unwrap()),
            3072
        );
        assert_eq!(merge_sequence(None, &proposed).unwrap(), proposed.to_vec());
        assert!(crate::catalog::is_sequence_key(
            &crate::catalog::sequence_key(7)
        ));
        assert!(!crate::catalog::is_sequence_key(b"something else"));
    }
}

#[cfg(test)]
mod publication_tests {
    use super::*;
    #[test]
    fn independent_publications_do_not_advance_snapshot_visibility_before_wait() {
        let store = super::tests::Memory::default();
        let clock = CommitClock::load(&store).unwrap();
        let first_key = vec![DATA_NAMESPACE, 1];
        let second_key = vec![DATA_NAMESPACE, 2];
        let first = VersionedStore::new(&store, &clock, 0)
            .publish_with_extra(
                &[BatchOperation::Put {
                    key: first_key.clone(),
                    value: b"first".to_vec(),
                }],
                Some(0),
                &[],
                |_| Ok(vec![]),
            )
            .unwrap();
        let second = VersionedStore::new(&store, &clock, 0)
            .publish_with_extra(
                &[BatchOperation::Put {
                    key: second_key.clone(),
                    value: b"second".to_vec(),
                }],
                Some(0),
                &[],
                |_| Ok(vec![]),
            )
            .unwrap();
        assert_eq!(clock.current(), 0);
        assert_eq!(
            VersionedStore::latest(&store, &clock)
                .get(&first_key)
                .unwrap(),
            None
        );
        assert_eq!(
            VersionedStore::latest(&store, &clock)
                .get(&second_key)
                .unwrap(),
            None
        );
        second.wait().unwrap();
        assert_eq!(clock.current(), 2);
        assert_eq!(
            VersionedStore::latest(&store, &clock)
                .get(&first_key)
                .unwrap(),
            Some(b"first".to_vec())
        );
        first.wait().unwrap();
        assert_eq!(
            clock.current(),
            2,
            "completion cannot move the durable prefix backwards"
        );
    }
}
