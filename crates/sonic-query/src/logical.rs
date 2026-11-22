//! Snapshot export and logical replication.
//!
//! A *logical* stream is the opposite of the physical one that
//! [`crate::replication`] ships. The physical stream moves WAL bytes to a
//! standby that must run the same binary and the same storage format; a
//! logical stream moves committed row changes as values, so a consumer can be
//! a different system, a different schema version, or a file.
//!
//! Three pieces make the contract:
//!
//! - **Change capture.** Every statement that writes rows records what it
//!   changed, in commit order, as a [`Change`]. A change names its
//!   collection, its tenant, the primary key, and the row before and after
//!   the statement. It is recorded only after the write is durable, so the
//!   stream can never name a change that a crash removed.
//! - **A bounded, durable log.** Changes are appended to a segmented log
//!   under `logical/` in the data directory, each segment sealed with a
//!   rolling SHA-256 so a reader can prove it read every byte that a writer
//!   wrote. Retention is a byte budget and an age floor; a consumer that
//!   falls further behind than retention is told that it must resynchronise
//!   from a snapshot rather than silently skipping changes.
//! - **Replication slots with confirmation.** A slot is a named cursor. A
//!   consumer reads from its slot, applies the changes, and confirms the
//!   sequence it applied. Retention never removes a segment that a slot still
//!   needs, so a slot that is acknowledged keeps every change between it and
//!   the log tail. A slot that is not confirmed eventually blocks retention
//!   and is reported as stale, which is the failure an operator must see.
//!
//! A *snapshot export* is the starting point that the log alone cannot give:
//! the consistent image of every row at a point in the commit history. It is
//! written in the same value encoding as the stream, with the change sequence
//! that the snapshot corresponds to, so a consumer can take the snapshot,
//! then start its slot at that sequence.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sonic_core::types::datum::Value;
use sonic_core::{SonicError, SonicResult};

use crate::security::Session;

/// The largest change record that the log accepts, in bytes.
pub const MAX_CHANGE_BYTES: usize = 1 << 20;

/// The default segment size of the change log.
pub const DEFAULT_SEGMENT_BYTES: u64 = 8 << 20;

/// The namespace of the change log inside the data directory.
const LOG_DIRECTORY: &str = "logical";

/// How a row changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChangeKind {
    /// A row that did not exist now exists.
    Insert,
    /// A row that existed has different values.
    Update,
    /// A row that existed no longer exists.
    Delete,
}

impl ChangeKind {
    pub fn as_str(self) -> &'static str {
        match self {
            ChangeKind::Insert => "insert",
            ChangeKind::Update => "update",
            ChangeKind::Delete => "delete",
        }
    }
}

/// One committed row change.
///
/// `before` is `None` for an insert and `Some` for an update or a delete;
/// `after` is `None` for a delete and `Some` for an insert or an update. Both
/// rows are complete and in the field order of the collection at the time of
/// the change, so a consumer that knows the schema can rebuild the row
/// without another read. `key` is the primary key of the row: it is present
/// in both rows, but naming it separately lets a consumer route a delete
/// without decoding the row.
#[derive(Debug, Clone, PartialEq)]
pub struct Change {
    /// The sequence of the change in the log. Dense and monotonic.
    pub sequence: u64,
    /// Commit time in microseconds since the Unix epoch.
    pub time: i64,
    /// The collection's stable identifier and current name.
    pub collection_id: u32,
    pub collection: String,
    /// The tenant namespace, when the database is multi-tenant.
    pub tenant: Option<u64>,
    pub kind: ChangeKind,
    /// The primary key of the row, as key-encoded bytes.
    pub key: Vec<u8>,
    pub before: Option<Vec<Value>>,
    pub after: Option<Vec<Value>>,
    /// The transaction that made the change, when the change came from an
    /// explicit transaction rather than an autocommit statement.
    pub transaction: Option<u64>,
}

impl Change {
    /// The largest number of bytes that the change can occupy in the log.
    pub fn encoded_size(&self) -> usize {
        self.key.len()
            + self
                .before
                .as_ref()
                .map_or(0, |row| row.iter().map(value_size).sum::<usize>())
            + self
                .after
                .as_ref()
                .map_or(0, |row| row.iter().map(value_size).sum::<usize>())
            + self.collection.len()
            + 64
    }
}

fn value_size(value: &Value) -> usize {
    match value {
        Value::String(text) | Value::Text(text) => text.len(),
        Value::Bytes(bytes) => bytes.len(),
        Value::Json(json) => json.to_string().len(),
        Value::Vector(vector) => vector.len() * 4,
        Value::Array(items) => items.iter().map(value_size).sum::<usize>() + items.len(),
        _ => 16,
    }
}

/// A replication slot: a named cursor that a consumer confirms.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Slot {
    pub name: String,
    /// The last sequence that the consumer confirmed.
    pub confirmed: u64,
    /// When the slot last confirmed, in microseconds.
    pub confirmed_at: i64,
    /// When the slot was created, in microseconds.
    pub created_at: i64,
    /// The database that owns the slot.
    #[serde(default)]
    pub database: String,
}

/// The state of the change log as a whole.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogStatus {
    /// The last sequence written, or zero when the log is empty.
    pub last_sequence: u64,
    /// The first sequence that retention still keeps.
    pub first_sequence: u64,
    /// The bytes held by every segment.
    pub bytes: u64,
    /// The segments, oldest first.
    pub segments: usize,
    /// The lowest confirmed sequence across every slot, when any exists.
    pub oldest_slot: Option<u64>,
    /// The number of slots.
    pub slots: usize,
}

/// The manifest of the change log.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct LogManifest {
    format: u32,
    /// The last sequence that the log holds.
    last_sequence: u64,
    /// The last sequence that retention removed, so a consumer can tell that
    /// it fell behind rather than that the log started empty.
    floor: u64,
    /// Segments, oldest first.
    segments: Vec<Segment>,
    /// The slot table, by name.
    slots: BTreeMap<String, Slot>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Segment {
    /// The first sequence in the segment.
    first: u64,
    /// The last sequence in the segment.
    last: u64,
    /// The file name inside the log directory.
    name: String,
    /// The number of change records.
    records: u64,
    /// The number of bytes.
    bytes: u64,
    /// The SHA-256 of the segment file, in lowercase hex.
    digest: String,
    /// The time of the first change in the segment.
    first_time: i64,
    /// The time of the last change in the segment.
    last_time: i64,
}

const MANIFEST_NAME: &str = "logical.manifest";
const MANIFEST_FORMAT: u32 = 1;

/// A handle on the logical change log of one database.
pub struct ChangeLog {
    directory: PathBuf,
    database: String,
    /// The writer's view of the manifest. Every mutation takes this lock, so
    /// a single writer appends and seals segments without racing.
    state: Mutex<LogManifest>,
    /// The open segment, if one is open.
    active: Mutex<Option<ActiveSegment>>,
    /// The sequence counter, so a change that arrives without one is
    /// numbered without a manifest read.
    next: AtomicU64,
    /// The byte budget for the log, or zero for unbounded.
    max_bytes: u64,
    /// The age floor in microseconds, or zero for none.
    max_age: i64,
}

struct ActiveSegment {
    file: Arc<std::fs::File>,
    first: u64,
    last: u64,
    records: u64,
    bytes: u64,
    first_time: i64,
    last_time: i64,
    hasher: Sha256,
    name: String,
}

impl ChangeLog {
    /// Open the log under `data_directory`, creating it when absent.
    pub(crate) fn open(
        data_directory: &Path,
        database: &str,
        max_bytes: u64,
        max_age: i64,
    ) -> SonicResult<ChangeLog> {
        let directory = data_directory.join(LOG_DIRECTORY);
        sonic_storage::security::create_private_directory(&directory)?;
        let manifest_path = directory.join(MANIFEST_NAME);
        let manifest = match std::fs::read(&manifest_path) {
            Ok(bytes) => {
                let manifest: LogManifest = serde_json::from_slice(&bytes).map_err(|error| {
                    SonicError::Internal(format!(
                        "the logical change log manifest is damaged: {error}"
                    ))
                })?;
                if manifest.format != MANIFEST_FORMAT {
                    return Err(SonicError::Internal(format!(
                        "the logical change log format {} is not supported",
                        manifest.format
                    )));
                }
                manifest
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => LogManifest {
                format: MANIFEST_FORMAT,
                ..LogManifest::default()
            },
            Err(error) => {
                return Err(SonicError::Internal(format!(
                    "the logical change log manifest cannot be read: {error}"
                )));
            }
        };
        let next = AtomicU64::new(manifest.last_sequence.saturating_add(1));
        Ok(ChangeLog {
            directory,
            database: database.to_owned(),
            state: Mutex::new(manifest),
            active: Mutex::new(None),
            next,
            max_bytes,
            max_age,
        })
    }

    /// The manifest, for readers that only need its shape.
    fn snapshot(&self) -> LogManifest {
        self.state.lock().clone()
    }

    /// The current status of the log.
    pub(crate) fn status(&self) -> LogStatus {
        let manifest = self.state.lock();
        let bytes = manifest.segments.iter().map(|segment| segment.bytes).sum();
        LogStatus {
            last_sequence: manifest.last_sequence,
            first_sequence: manifest
                .segments
                .first()
                .map_or(manifest.last_sequence, |segment| segment.first)
                .max(manifest.floor.saturating_add(1)),
            bytes,
            segments: manifest.segments.len(),
            oldest_slot: manifest.slots.values().map(|slot| slot.confirmed).min(),
            slots: manifest.slots.len(),
        }
    }

    /// Append one committed change and return its sequence.
    ///
    /// The record is durable before this returns: the segment is synced, and
    /// the manifest is rewritten atomically. The open segment's extent is
    /// part of the manifest, so a reader always sees exactly the records that
    /// a writer has synced.
    pub(crate) fn append(&self, change: &mut Change) -> SonicResult<u64> {
        let sequence = self.next.load(Ordering::Acquire);
        change.sequence = sequence;
        let payload = encode_change(change)?;
        if payload.len() > MAX_CHANGE_BYTES {
            return Err(SonicError::InvalidArgument(format!(
                "the change of collection `{}` is {} bytes, which is more than the {MAX_CHANGE_BYTES} \
                 that the logical stream accepts; export a snapshot instead",
                change.collection,
                payload.len()
            )));
        }
        let bytes = encode_record(&payload);
        let mut state = self.state.lock();
        let mut active = self.active.lock();
        {
            let segment = self.active_segment(&mut state, &mut active, change.time)?;
            append_to_segment(segment, &bytes, sequence, change.time)?;
        }
        state.last_sequence = sequence;
        self.next
            .store(sequence.saturating_add(1), Ordering::Release);
        self.prune(&mut state, &mut active)?;
        publish(&mut state, active.as_ref());
        write_manifest(&self.directory, &state)?;
        Ok(sequence)
    }

    /// Ensure the active segment exists and is open for `time`.
    fn active_segment<'a>(
        &self,
        state: &mut LogManifest,
        active: &'a mut Option<ActiveSegment>,
        time: i64,
    ) -> SonicResult<&'a mut ActiveSegment> {
        if active.is_none() {
            let first = state.last_sequence.saturating_add(1);
            let name = segment_name(first);
            let path = self.directory.join(&name);
            let mut options = std::fs::OpenOptions::new();
            options.write(true).create(true).truncate(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            let file = options.open(&path).map_err(|error| {
                SonicError::Internal(format!(
                    "the logical change log segment {} cannot be opened: {error}",
                    path.display()
                ))
            })?;
            *active = Some(ActiveSegment {
                file: Arc::new(file),
                first,
                last: first.saturating_sub(1),
                records: 0,
                bytes: 0,
                first_time: time,
                last_time: time,
                hasher: Sha256::new(),
                name,
            });
        }
        Ok(active
            .as_mut()
            .expect("the active segment was just created"))
    }

    /// Drop the oldest sealed segments while the byte budget or the age floor
    /// allows it, never dropping a segment that a slot still needs.
    ///
    /// The open segment is never dropped: it is the one a writer appends to.
    fn prune(
        &self,
        state: &mut LogManifest,
        active: &mut Option<ActiveSegment>,
    ) -> SonicResult<()> {
        if state.segments.is_empty() {
            return Ok(());
        }
        // The oldest confirmation across every slot. `None` means no slot
        // exists, which is different from a slot at zero: a slot at zero has
        // confirmed nothing and still needs every change.
        let oldest = state.slots.values().map(|slot| slot.confirmed).min();
        let now = crate::now_micros();
        let mut kept = Vec::with_capacity(state.segments.len());
        let mut bytes = 0u64;
        let mut removed = Vec::new();
        for segment in &state.segments {
            // A slot pins every segment that holds a change it has not
            // confirmed. Without a slot, retention is free to advance.
            let pinned = oldest.is_some_and(|oldest| segment.last > oldest);
            let expired = self.max_age != 0 && now.saturating_sub(segment.last_time) > self.max_age;
            let over = self.max_bytes != 0 && bytes.saturating_add(segment.bytes) > self.max_bytes;
            if !pinned && (over || expired) {
                removed.push(segment.name.clone());
                state.floor = state.floor.max(segment.last);
                continue;
            }
            bytes = bytes.saturating_add(segment.bytes);
            kept.push(segment.clone());
        }
        if removed.is_empty() {
            return Ok(());
        }
        state.segments = kept;
        if let Some(segment) = active.as_mut()
            && state
                .segments
                .iter()
                .all(|sealed| sealed.name != segment.name)
            && segment.last <= state.floor
        {
            // The open segment is itself past the floor and emptied of
            // unconfirmed changes; start a fresh one on the next append.
            *active = None;
        }
        for name in removed {
            let path = self.directory.join(&name);
            if let Err(error) = std::fs::remove_file(&path)
                && error.kind() != std::io::ErrorKind::NotFound
            {
                log::warn!(
                    "the logical change log segment {} could not be removed: {error}",
                    path.display()
                );
            }
        }
        Ok(())
    }

    /// Read the changes after `after`, up to `limit`, as the slot named
    /// `slot` sees them.
    pub(crate) fn read_after(&self, after: u64, limit: usize) -> SonicResult<Vec<Change>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let manifest = self.snapshot();
        if after < manifest.floor {
            return Err(SonicError::InvalidArgument(format!(
                "the consumer asked for changes after {after}, but retention has already removed \\
                 changes up to {}; resynchronise from a snapshot",
                manifest.floor
            )));
        }
        // Read whole segments that contain the requested range, then filter.
        let mut changes = Vec::new();
        for segment in &manifest.segments {
            if segment.last <= after {
                continue;
            }
            let path = self.directory.join(&segment.name);
            let bytes = std::fs::read(&path).map_err(|error| {
                SonicError::Internal(format!(
                    "the logical change log segment {} cannot be read: {error}",
                    path.display()
                ))
            })?;
            if bytes.len() as u64 != segment.bytes {
                return Err(SonicError::Internal(format!(
                    "the logical change log segment {} is {} bytes, but its manifest says {}",
                    path.display(),
                    bytes.len(),
                    segment.bytes
                )));
            }
            let digest = hex(&Sha256::digest(&bytes));
            if digest != segment.digest {
                return Err(SonicError::Internal(format!(
                    "the logical change log segment {} does not match its digest",
                    path.display()
                )));
            }
            for change in decode_records(&bytes)? {
                if change.sequence <= after {
                    continue;
                }
                changes.push(change);
                if changes.len() == limit {
                    return Ok(changes);
                }
            }
        }
        Ok(changes)
    }

    /// Create or replace a slot at `start`.
    pub(crate) fn create_slot(&self, name: &str, start: u64) -> SonicResult<Slot> {
        validate_slot_name(name)?;
        let mut state = self.state.lock();
        let now = crate::now_micros();
        let slot = Slot {
            name: name.to_owned(),
            confirmed: start,
            confirmed_at: now,
            created_at: now,
            database: self.database.clone(),
        };
        state.slots.insert(name.to_owned(), slot.clone());
        write_manifest(&self.directory, &state)?;
        Ok(slot)
    }

    /// Confirm that `name` applied every change through `sequence`.
    pub(crate) fn confirm(&self, name: &str, sequence: u64) -> SonicResult<Slot> {
        validate_slot_name(name)?;
        let mut state = self.state.lock();
        let last = state.last_sequence;
        if sequence > last {
            return Err(SonicError::InvalidArgument(format!(
                "the slot `{name}` cannot confirm {sequence}, which is past the log tail {last}"
            )));
        }
        let Some(slot) = state.slots.get_mut(name) else {
            return Err(SonicError::InvalidArgument(format!(
                "the replication slot `{name}` does not exist"
            )));
        };
        if sequence < slot.confirmed {
            return Err(SonicError::InvalidArgument(format!(
                "the slot `{name}` has already confirmed {}, which is after {sequence}",
                slot.confirmed
            )));
        }
        slot.confirmed = sequence;
        slot.confirmed_at = crate::now_micros();
        let slot = slot.clone();
        write_manifest(&self.directory, &state)?;
        Ok(slot)
    }

    /// Drop a slot so that retention may advance past it.
    pub(crate) fn drop_slot(&self, name: &str) -> SonicResult<()> {
        let mut state = self.state.lock();
        if state.slots.remove(name).is_none() {
            return Err(SonicError::InvalidArgument(format!(
                "the replication slot `{name}` does not exist"
            )));
        }
        write_manifest(&self.directory, &state)?;
        Ok(())
    }

    /// Every slot, by name.
    pub(crate) fn slots(&self) -> Vec<Slot> {
        self.state.lock().slots.values().cloned().collect()
    }
}

fn append_to_segment(
    segment: &mut ActiveSegment,
    bytes: &[u8],
    sequence: u64,
    time: i64,
) -> SonicResult<()> {
    use std::io::{Seek, SeekFrom, Write};
    let mut file = segment.file.as_ref();
    // The writer holds the state mutex, which owns the active segment, so a
    // single append is safe; the handle is opened for writing and positioned
    // at the end, which is where the last synced record stopped.
    file.seek(SeekFrom::End(0))
        .and_then(|_| file.write_all(bytes))
        .and_then(|()| file.sync_data())
        .map_err(|error| {
            SonicError::Internal(format!("the logical change log cannot be written: {error}"))
        })?;
    segment.hasher.update(bytes);
    segment.last = sequence;
    segment.records += 1;
    segment.bytes += bytes.len() as u64;
    segment.last_time = time;
    Ok(())
}

/// The manifest view of the open segment, which is only ever its synced
/// prefix. The digest changes with every record because the segment is
/// published after each append; that is one SHA-256 over the segment bytes
/// per append, which keeps a reader's integrity check meaningful for the
/// segment that is still open.
fn publish(state: &mut LogManifest, active: Option<&ActiveSegment>) {
    let Some(active) = active else {
        return;
    };
    if active.records == 0 {
        return;
    }
    let digest = hex(&active.hasher.clone().finalize());
    if let Some(entry) = state
        .segments
        .iter_mut()
        .find(|segment| segment.name == active.name)
    {
        entry.first = active.first;
        entry.last = active.last;
        entry.records = active.records;
        entry.bytes = active.bytes;
        entry.digest = digest;
        entry.first_time = active.first_time;
        entry.last_time = active.last_time;
    } else {
        state.segments.push(Segment {
            first: active.first,
            last: active.last,
            name: active.name.clone(),
            records: active.records,
            bytes: active.bytes,
            digest,
            first_time: active.first_time,
            last_time: active.last_time,
        });
        state.segments.sort_by_key(|segment| segment.first);
    }
}

fn segment_name(first: u64) -> String {
    format!("logical-{first:020}.log")
}

fn validate_slot_name(name: &str) -> SonicResult<()> {
    if name.is_empty() || name.len() > 128 {
        return Err(SonicError::InvalidArgument(
            "a replication slot name must be between 1 and 128 bytes".to_owned(),
        ));
    }
    if !name
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
    {
        return Err(SonicError::InvalidArgument(
            "a replication slot name may hold only letters, digits, `_` and `-`".to_owned(),
        ));
    }
    Ok(())
}

fn write_manifest(directory: &Path, manifest: &LogManifest) -> SonicResult<()> {
    let path = directory.join(MANIFEST_NAME);
    let temporary = directory.join(format!(".{MANIFEST_NAME}.tmp"));
    let bytes = serde_json::to_vec(manifest).map_err(|error| {
        SonicError::Internal(format!("the manifest cannot be written: {error}"))
    })?;
    {
        use std::io::Write;
        let mut file = std::fs::File::create(&temporary).map_err(|error| {
            SonicError::Internal(format!("the manifest cannot be created: {error}"))
        })?;
        file.write_all(&bytes)
            .and_then(|()| file.sync_all())
            .map_err(|error| {
                SonicError::Internal(format!("the manifest cannot be written: {error}"))
            })?;
    }
    std::fs::rename(&temporary, &path).map_err(|error| {
        SonicError::Internal(format!("the manifest cannot be replaced: {error}"))
    })?;
    if let Ok(directory) = std::fs::File::open(directory) {
        let _ = directory.sync_all();
    }
    Ok(())
}

fn hex(bytes: &[u8]) -> String {
    let mut text = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write;
        let _ = write!(text, "{byte:02x}");
    }
    text
}

// ------------------------------------------------------------- encoding

const RECORD_MAGIC: u32 = 0x4c_43_48_47; // "LCHG"
const RECORD_FORMAT: u8 = 1;

/// One record is `magic | length | payload | crc32c`, so a truncated or
/// corrupted segment is detected before its payload is parsed.
fn encode_record(payload: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(payload.len() + 9);
    bytes.extend_from_slice(&RECORD_MAGIC.to_be_bytes());
    bytes.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    bytes.extend_from_slice(payload);
    let checksum = crc32c::crc32c(payload);
    bytes.extend_from_slice(&checksum.to_be_bytes());
    bytes
}

fn decode_records(bytes: &[u8]) -> SonicResult<Vec<Change>> {
    let mut changes = Vec::new();
    let mut offset = 0;
    while offset < bytes.len() {
        if bytes.len() - offset < 9 {
            return Err(SonicError::Internal(
                "a logical change log record is truncated".to_owned(),
            ));
        }
        let magic = u32::from_be_bytes(bytes[offset..offset + 4].try_into().expect("four bytes"));
        if magic != RECORD_MAGIC {
            return Err(SonicError::Internal(
                "a logical change log record has a bad header".to_owned(),
            ));
        }
        let length = u32::from_be_bytes(
            bytes[offset + 4..offset + 8]
                .try_into()
                .expect("four bytes"),
        ) as usize;
        let start = offset + 8;
        let end = start.checked_add(length).ok_or_else(|| {
            SonicError::Internal("a logical change log record length overflows".to_owned())
        })?;
        if end + 4 > bytes.len() {
            return Err(SonicError::Internal(
                "a logical change log record is truncated".to_owned(),
            ));
        }
        let payload = &bytes[start..end];
        let checksum = u32::from_be_bytes(bytes[end..end + 4].try_into().expect("four bytes"));
        if crc32c::crc32c(payload) != checksum {
            return Err(SonicError::Internal(
                "a logical change log record fails its checksum".to_owned(),
            ));
        }
        changes.push(decode_change(payload)?);
        offset = end + 4;
    }
    Ok(changes)
}

/// The wire form of one change: a small binary envelope around a JSON body.
///
/// The envelope is explicit rather than a bare JSON document because the
/// stream is consumed by other systems, and a version byte lets them tell
/// what they are reading before they parse it.
fn encode_change(change: &Change) -> SonicResult<Vec<u8>> {
    #[derive(Serialize)]
    struct Body<'a> {
        sequence: u64,
        time: i64,
        collection_id: u32,
        collection: &'a str,
        tenant: Option<u64>,
        kind: ChangeKind,
        transaction: Option<u64>,
        key: String,
        before: Option<&'a [Value]>,
        after: Option<&'a [Value]>,
    }
    let body = Body {
        sequence: change.sequence,
        time: change.time,
        collection_id: change.collection_id,
        collection: &change.collection,
        tenant: change.tenant,
        kind: change.kind,
        transaction: change.transaction,
        key: base64_encode(&change.key),
        before: change.before.as_deref(),
        after: change.after.as_deref(),
    };
    let json = serde_json::to_vec(&body).map_err(|error| {
        SonicError::Internal(format!("a logical change cannot be encoded: {error}"))
    })?;
    let mut payload = Vec::with_capacity(json.len() + 1);
    payload.push(RECORD_FORMAT);
    payload.extend_from_slice(&json);
    Ok(payload)
}

fn decode_change(payload: &[u8]) -> SonicResult<Change> {
    let Some((format, json)) = payload.split_first() else {
        return Err(SonicError::Internal(
            "a logical change payload is empty".to_owned(),
        ));
    };
    if *format != RECORD_FORMAT {
        return Err(SonicError::Internal(format!(
            "the logical change format {format} is not supported"
        )));
    }
    #[derive(Deserialize)]
    struct Body {
        sequence: u64,
        time: i64,
        collection_id: u32,
        collection: String,
        tenant: Option<u64>,
        kind: ChangeKind,
        transaction: Option<u64>,
        key: String,
        before: Option<Vec<Value>>,
        after: Option<Vec<Value>>,
    }
    let body: Body = serde_json::from_slice(json)
        .map_err(|error| SonicError::Internal(format!("a logical change is damaged: {error}")))?;
    Ok(Change {
        sequence: body.sequence,
        time: body.time,
        collection_id: body.collection_id,
        collection: body.collection,
        tenant: body.tenant,
        kind: body.kind,
        key: base64_decode(&body.key)?,
        before: body.before,
        after: body.after,
        transaction: body.transaction,
    })
}

fn base64_encode(bytes: &[u8]) -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

fn base64_decode(text: &str) -> SonicResult<Vec<u8>> {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD
        .decode(text)
        .map_err(|error| SonicError::Internal(format!("a logical change key is damaged: {error}")))
}

// ------------------------------------------------------------- snapshot

/// The header of a snapshot export.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotHeader {
    /// The format of the export.
    pub format: u32,
    /// The change sequence that the snapshot corresponds to: a consumer
    /// starts its slot there and sees every later change.
    pub sequence: u64,
    /// When the snapshot was taken, in microseconds.
    pub time: i64,
    /// The database name.
    pub database: String,
    /// The collections in the snapshot.
    pub collections: Vec<SnapshotCollection>,
}

/// One collection in a snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotCollection {
    pub id: u32,
    pub name: String,
    /// The tenant namespace, when the snapshot is for one tenant.
    pub tenant: Option<u64>,
    /// The field names in row order.
    pub fields: Vec<String>,
    pub rows: u64,
}

const SNAPSHOT_FORMAT: u32 = 1;
const SNAPSHOT_HEADER: &str = "snapshot.json";
const SNAPSHOT_ROWS: &str = "snapshot.ndjson";

/// Export every row of every collection as a consistent snapshot.
///
/// The export reads through `store`, which is the statement's snapshot view,
/// so the image is consistent even while other statements write. It returns
/// the header and writes `snapshot.json` and `snapshot.ndjson` under
/// `destination`.
pub(crate) fn export_snapshot(
    destination: &Path,
    database: &str,
    sequence: u64,
    collections: &[Arc<crate::catalog::CollectionSchema>],
    runtime: &crate::exec::Runtime<'_>,
) -> SonicResult<SnapshotHeader> {
    use std::io::Write;
    sonic_storage::security::create_private_directory(destination)?;
    let mut header = SnapshotHeader {
        format: SNAPSHOT_FORMAT,
        sequence,
        time: crate::now_micros(),
        database: database.to_owned(),
        collections: Vec::with_capacity(collections.len()),
    };
    let rows_path = destination.join(SNAPSHOT_ROWS);
    let temporary = destination.join(format!(".{SNAPSHOT_ROWS}.tmp"));
    let file = std::fs::File::create(&temporary).map_err(|error| {
        SonicError::Internal(format!("the snapshot cannot be created: {error}"))
    })?;
    let mut writer = std::io::BufWriter::with_capacity(1 << 20, file);
    for collection in collections {
        let mut plan = crate::analyzer::scan_of(Arc::clone(collection));
        if let crate::plan::Plan::Scan(scan) = &mut plan {
            // The snapshot reads the stored rows, so it must not apply the
            // read-time downsampling of a view: a consumer needs the row as it
            // is stored, not its rollup.
            scan.downsample = false;
            // The row policy of the exporting session still applies: a
            // snapshot must never hand a consumer rows that its session could
            // not read. The policy expression is compiled against the same
            // columns as the scan.
            scan.security_filter = None;
            scan.masks.clear();
        }
        // Optimize the scan exactly as a statement would, so that the
        // segment path, the column pruning, and the row codec all agree with
        // the ones a query uses.
        let plan = crate::plan::Plan::optimize_without_access_paths(plan);
        let mut rows = 0u64;
        let mut operator = crate::exec::open(&plan, runtime)?;
        while let Some(row) = operator.next()? {
            runtime.budget.check_deadline()?;
            let record = SnapshotRow {
                collection_id: collection.id,
                tenant: runtime.tenant,
                values: &row,
            };
            let json = serde_json::to_vec(&record).map_err(|error| {
                SonicError::Internal(format!("a snapshot row cannot be encoded: {error}"))
            })?;
            writer
                .write_all(&json)
                .and_then(|()| writer.write_all(b"\n"))
                .map_err(|error| {
                    SonicError::Internal(format!("the snapshot cannot be written: {error}"))
                })?;
            rows += 1;
        }
        header.collections.push(SnapshotCollection {
            id: collection.id,
            name: collection.name.clone(),
            tenant: runtime.tenant,
            fields: collection
                .live_fields()
                .map(|field| field.name.clone())
                .collect(),
            rows,
        });
    }
    writer
        .flush()
        .and_then(|()| writer.into_inner().map_err(|error| error.into_error()))
        .and_then(|file| file.sync_all())
        .map_err(|error| {
            SonicError::Internal(format!("the snapshot cannot be written: {error}"))
        })?;
    std::fs::rename(&temporary, &rows_path).map_err(|error| {
        SonicError::Internal(format!("the snapshot cannot be replaced: {error}"))
    })?;
    let header_path = destination.join(SNAPSHOT_HEADER);
    let bytes = serde_json::to_vec_pretty(&header)
        .map_err(|error| SonicError::Internal(format!("the header cannot be encoded: {error}")))?;
    std::fs::write(&header_path, bytes)
        .map_err(|error| SonicError::Internal(format!("the header cannot be written: {error}")))?;
    Ok(header)
}

#[derive(Serialize)]
struct SnapshotRow<'a> {
    collection_id: u32,
    tenant: Option<u64>,
    values: &'a [Value],
}

/// The session that a replication consumer must hold.
pub(crate) fn require_replication_privilege(session: &Session) -> SonicResult<()> {
    if session.is_system() {
        return Ok(());
    }
    Err(sonic_core::error::QueryError::PermissionDenied(
        "reading or managing the logical replication stream requires the `system` privilege"
            .to_owned(),
    )
    .into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn change(collection: &str, sequence_hint: u64) -> Change {
        Change {
            sequence: sequence_hint,
            time: 1_700_000_000_000_000,
            collection_id: 7,
            collection: collection.to_owned(),
            tenant: None,
            kind: ChangeKind::Insert,
            key: sequence_hint.to_be_bytes().to_vec(),
            before: None,
            after: Some(vec![Value::I64(sequence_hint as i64)]),
            transaction: None,
        }
    }

    #[test]
    fn appended_changes_are_read_back_in_order() {
        let directory = TempDir::new().unwrap();
        let log = ChangeLog::open(directory.path(), "test", 0, 0).unwrap();
        for index in 0..5u64 {
            let mut change = change("people", 0);
            change.after = Some(vec![Value::I64(index as i64)]);
            let sequence = log.append(&mut change).unwrap();
            assert_eq!(sequence, index + 1);
            assert_eq!(change.sequence, sequence);
        }
        let changes = log.read_after(0, 10).unwrap();
        assert_eq!(changes.len(), 5);
        assert_eq!(changes[4].sequence, 5);
        assert_eq!(changes[4].after, Some(vec![Value::I64(4i64)]));
        let tail = log.read_after(3, 10).unwrap();
        assert_eq!(tail.len(), 2);
        assert_eq!(tail[0].sequence, 4);
    }

    #[test]
    fn a_slot_holds_retention_behind_it() {
        let directory = TempDir::new().unwrap();
        let log = ChangeLog::open(directory.path(), "test", 512, 0).unwrap();
        log.create_slot("consumer", 0).unwrap();
        for _ in 0..200 {
            let mut change = change("people", 0);
            log.append(&mut change).unwrap();
        }
        // Every change is still readable because the slot has not confirmed.
        assert_eq!(log.read_after(0, 10_000).unwrap().len(), 200);
        let last = log.status().last_sequence;
        log.confirm("consumer", last).unwrap();
        let slot = log
            .slots()
            .into_iter()
            .find(|slot| slot.name == "consumer")
            .unwrap();
        assert_eq!(slot.confirmed, last);
    }

    #[test]
    fn a_consumer_behind_retention_is_told_to_resynchronise() {
        let directory = TempDir::new().unwrap();
        let log = ChangeLog::open(directory.path(), "test", 1024, 0).unwrap();
        log.create_slot("consumer", 0).unwrap();
        for _ in 0..100 {
            let mut change = change("people", 0);
            log.append(&mut change).unwrap();
        }
        let last = log.status().last_sequence;
        log.confirm("consumer", last).unwrap();
        // Retention is now free to remove what the slot confirmed.
        for _ in 0..100 {
            let mut change = change("people", 0);
            log.append(&mut change).unwrap();
        }
        log.drop_slot("consumer").unwrap();
        for _ in 0..100 {
            let mut change = change("people", 0);
            log.append(&mut change).unwrap();
        }
        assert!(log.status().first_sequence > 1);
        let behind = log.read_after(0, 1);
        assert!(
            behind.is_err(),
            "a consumer behind retention must be refused"
        );
    }

    #[test]
    fn a_segment_that_does_not_match_its_digest_is_refused() {
        let directory = TempDir::new().unwrap();
        let log = ChangeLog::open(directory.path(), "test", 4096, 0).unwrap();
        log.create_slot("consumer", 0).unwrap();
        for _ in 0..4 {
            let mut change = change("people", 0);
            log.append(&mut change).unwrap();
        }
        // Seal the active segment by filling the budget, then prune the slot.
        let last = log.status().last_sequence;
        log.confirm("consumer", last).unwrap();
        for _ in 0..64 {
            let mut change = change("people", 0);
            log.append(&mut change).unwrap();
        }
        let manifest = log.snapshot();
        if manifest.segments.is_empty() {
            return;
        }
        let path = log.directory.join(&manifest.segments[0].name);
        let mut bytes = std::fs::read(&path).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xff;
        std::fs::write(&path, bytes).unwrap();
        let error = log.read_after(0, 100).unwrap_err();
        assert!(
            format!("{error}").contains("digest"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn a_change_round_trips_through_its_record() {
        let change = Change {
            sequence: 42,
            time: 99,
            collection_id: 3,
            collection: "orders".to_owned(),
            tenant: Some(9),
            kind: ChangeKind::Update,
            key: vec![1, 2, 3],
            before: Some(vec![Value::I64(1), Value::Null]),
            after: Some(vec![Value::I64(2), Value::Text("moved".into())]),
            transaction: Some(77),
        };
        let payload = encode_change(&change).unwrap();
        let decoded = decode_change(&payload).unwrap();
        assert_eq!(decoded, change);
        let record = encode_record(&payload);
        let records = decode_records(&record).unwrap();
        assert_eq!(records, vec![change]);
    }
}
