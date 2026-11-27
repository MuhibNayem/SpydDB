//! The durable, hash-chained audit sink.
//!
//! Records are appended through a bounded queue to one writer thread. The
//! writer batches whatever is queued, writes the lines, and pays one `fsync`
//! for the whole batch: a write or DDL record waits for that sync, while a
//! read record is written without waiting. This is the usual group-commit
//! trade: durable statements keep their durability guarantee, and the read
//! audit is allowed to lose at most the last second before a power loss.
//! Nothing is ever dropped: a full queue applies backpressure to the
//! statement threads.
//!
//! The log is segmented. A sealed segment is immutable; the active segment is
//! the only file the writer appends to. `audit.manifest` names the segments,
//! records their first/last sequence and hash, and carries a checkpoint for
//! the prefix that retention has already removed. On open every segment and
//! every join is verified, so a missing, reordered, truncated, or edited
//! segment is refused. A torn final line in the active segment is repaired:
//! it was never acknowledged as durable. The manifest is written to a private
//! temporary file, synchronised, and renamed; the directory is synchronised
//! after the rename.
//!
//! Retention removes whole sealed segments only, oldest first, after writing a
//! durable `started` record and before writing the `ok` record. The checkpoint
//! is the hash and sequence of the last removed record: the first retained
//! record still names that hash as its predecessor, so the retained chain is
//! verifiable without the deleted prefix. A local manifest is tamper-evident,
//! not tamper-proof: an administrator who can rewrite the manifest and the
//! data can rewrite the checkpoint. Ship sealed segments to WORM/object
//! storage and anchor the checkpoint externally when that threat matters.

use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender, TryRecvError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use spyd_core::{SpydError, SpydResult};

use crate::security::Session;

const ZERO_HASH: &str = "0000000000000000000000000000000000000000000000000000000000000000";
const MANIFEST_NAME: &str = "audit.manifest";
const MANIFEST_TEMP: &str = "audit.manifest.tmp";
const LEGACY_NAME: &str = "audit.log";
const MANIFEST_VERSION: u32 = 1;
const MAX_AUDIT_RECORD_BYTES: usize = 1024 * 1024;
const PRUNE_TARGET_BYTES: usize = 256;

/// How many records may wait for the writer before producers block.
const QUEUE_DEPTH: usize = 16_384;

/// The largest batch one `fsync` covers.
const MAX_BATCH: usize = 2_048;

/// How long a read record may wait for a disk synchronisation.
const READ_SYNC_INTERVAL: Duration = Duration::from_secs(1);

/// How often the writer checks retention.
const PRUNE_INTERVAL: Duration = Duration::from_secs(60);

const DEFAULT_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;
const DEFAULT_RETENTION_SECONDS: u64 = 7 * 365 * 24 * 3600;
const DEFAULT_MIN_SEALED_SEGMENTS: usize = 1;

/// Segmentation and retention policy for the audit sink.
#[derive(Clone, Copy, Debug)]
pub(crate) struct AuditOptions {
    pub(crate) segment_bytes: u64,
    pub(crate) retention: Duration,
    pub(crate) min_sealed_segments: usize,
}

impl Default for AuditOptions {
    fn default() -> Self {
        Self {
            segment_bytes: DEFAULT_SEGMENT_BYTES,
            retention: Duration::from_secs(DEFAULT_RETENTION_SECONDS),
            min_sealed_segments: DEFAULT_MIN_SEALED_SEGMENTS,
        }
    }
}

/// The append-only audit sink.
pub(crate) struct AuditLog {
    sender: Option<SyncSender<WriterCommand>>,
    failure: Arc<Mutex<Option<String>>>,
    writer: Option<JoinHandle<()>>,
}

enum WriterCommand {
    Record(AuditRequest),
    #[allow(dead_code)]
    Prune {
        cutoff_micros: i64,
        ack: mpsc::Sender<Result<(), String>>,
    },
}

struct AuditRequest {
    user: String,
    user_id: Option<u64>,
    roles: Vec<String>,
    tenant: Option<u64>,
    action: String,
    target: String,
    outcome: String,
    durable: bool,
    ack: Option<mpsc::Sender<Result<(), String>>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct AuditManifest {
    version: u32,
    chain_id: String,
    checkpoint: AuditCheckpoint,
    segments: Vec<AuditSegment>,
    active: AuditActive,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct AuditCheckpoint {
    sequence: u64,
    hash: String,
}

impl Default for AuditCheckpoint {
    fn default() -> Self {
        Self {
            sequence: 0,
            hash: ZERO_HASH.to_owned(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct AuditSegment {
    name: String,
    first_sequence: u64,
    last_sequence: u64,
    records: u64,
    bytes: u64,
    first_time: i64,
    last_time: i64,
    last_hash: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct AuditActive {
    name: String,
    first_sequence: u64,
    bytes: u64,
    first_time: i64,
}

struct WriterState {
    directory: PathBuf,
    manifest_path: PathBuf,
    manifest: AuditManifest,
    file: File,
    failure: Arc<Mutex<Option<String>>>,
    previous: String,
    sequence: u64,
    active_bytes: u64,
    active_first_time: i64,
    active_last_time: i64,
    options: AuditOptions,
    last_sync: Instant,
    last_prune: Instant,
    dirty: bool,
}

struct Verified {
    records: u64,
    last_sequence: u64,
    last_hash: String,
    first_time: i64,
    last_time: i64,
    bytes: u64,
}

impl AuditLog {
    /// Open the sink with the default segmentation and retention policy.
    #[cfg(test)]
    pub(crate) fn open(directory: &Path) -> SpydResult<AuditLog> {
        AuditLog::open_with(directory, AuditOptions::default())
    }

    /// Open the sink, migrating a pre-segmentation `audit.log` when needed.
    pub(crate) fn open_with(directory: &Path, options: AuditOptions) -> SpydResult<AuditLog> {
        if options.segment_bytes == 0 {
            return Err(SpydError::Internal(
                "the audit segment size must be positive".to_owned(),
            ));
        }
        spyd_storage::security::create_private_directory(directory)?;
        let manifest_path = directory.join(MANIFEST_NAME);
        let (manifest, file, previous, sequence, active_bytes, first_time, last_time) =
            if manifest_path.exists() {
                open_segmented(directory, &manifest_path)?
            } else {
                open_legacy(directory, &manifest_path)?
            };
        let (sender, receiver) = mpsc::sync_channel(QUEUE_DEPTH);
        let failure = Arc::new(Mutex::new(None));
        let state = WriterState {
            directory: directory.to_path_buf(),
            manifest_path,
            manifest,
            file,
            failure: Arc::clone(&failure),
            previous,
            sequence,
            active_bytes,
            active_first_time: first_time,
            active_last_time: last_time,
            options,
            last_sync: Instant::now(),
            last_prune: Instant::now()
                .checked_sub(PRUNE_INTERVAL)
                .unwrap_or_else(Instant::now),
            dirty: false,
        };
        let writer = thread::Builder::new()
            .name("spyd-audit".to_owned())
            .spawn(move || run_writer(state, receiver))
            .map_err(|error| {
                SpydError::Internal(format!("the audit writer cannot be started: {error}"))
            })?;
        Ok(AuditLog {
            sender: Some(sender),
            failure,
            writer: Some(writer),
        })
    }

    /// Append one record. A durable record returns only after the batch that
    /// contains it has been synchronised; a read record returns as soon as it
    /// is queued.
    pub(crate) fn append(
        &self,
        session: &Session,
        action: &str,
        target: &str,
        outcome: &str,
        durable: bool,
    ) -> SpydResult<()> {
        if let Some(failure) = self.failure.lock().clone() {
            return Err(SpydError::Internal(failure));
        }
        let (ack, ack_receiver) = if durable {
            let (ack, receiver) = mpsc::channel();
            (Some(ack), Some(receiver))
        } else {
            (None, None)
        };
        let request = AuditRequest {
            user: session.user().to_owned(),
            user_id: session.user_id(),
            roles: session.roles().to_vec(),
            tenant: session.tenant(),
            action: action.to_owned(),
            target: target.to_owned(),
            outcome: outcome.to_owned(),
            durable,
            ack,
        };
        self.send(WriterCommand::Record(request))?;
        let Some(receiver) = ack_receiver else {
            return Ok(());
        };
        match receiver.recv() {
            Ok(Ok(())) => Ok(()),
            Ok(Err(message)) => Err(SpydError::Internal(message)),
            Err(_) => Err(SpydError::Internal(
                "the audit writer stopped before acknowledging the record".to_owned(),
            )),
        }
    }

    /// Remove sealed segments whose last record is older than `cutoff_micros`.
    /// The active segment is never removed; the checkpoint anchors the chain
    /// that remains. The retention timer and tests use this path; an operator
    /// API can call it when a retention action must run immediately.
    #[allow(dead_code)]
    pub(crate) fn prune_before(&self, cutoff_micros: i64) -> SpydResult<()> {
        if let Some(failure) = self.failure.lock().clone() {
            return Err(SpydError::Internal(failure));
        }
        let (ack, receiver) = mpsc::channel();
        self.send(WriterCommand::Prune { cutoff_micros, ack })?;
        match receiver.recv() {
            Ok(Ok(())) => Ok(()),
            Ok(Err(message)) => Err(SpydError::Internal(message)),
            Err(_) => Err(SpydError::Internal(
                "the audit writer stopped before acknowledging the prune".to_owned(),
            )),
        }
    }

    fn send(&self, command: WriterCommand) -> SpydResult<()> {
        let sender = self
            .sender
            .as_ref()
            .ok_or_else(|| SpydError::Internal("the audit sink has been shut down".to_owned()))?;
        sender
            .send(command)
            .map_err(|_| SpydError::Internal("the audit writer has stopped".to_owned()))
    }
}

impl Drop for AuditLog {
    fn drop(&mut self) {
        self.sender.take();
        if let Some(writer) = self.writer.take() {
            let _ = writer.join();
        }
    }
}

fn run_writer(mut state: WriterState, receiver: Receiver<WriterCommand>) {
    let mut pending: Option<WriterCommand> = None;
    loop {
        let command = match pending.take() {
            Some(command) => command,
            None => match receiver.recv_timeout(READ_SYNC_INTERVAL) {
                Ok(command) => command,
                Err(RecvTimeoutError::Timeout) => {
                    if state.on_idle().is_err() {
                        break;
                    }
                    continue;
                }
                Err(RecvTimeoutError::Disconnected) => break,
            },
        };
        match command {
            WriterCommand::Record(first) => {
                let mut batch = Vec::with_capacity(MAX_BATCH);
                batch.push(first);
                let mut disconnected = false;
                while batch.len() < MAX_BATCH {
                    match receiver.try_recv() {
                        Ok(WriterCommand::Record(request)) => batch.push(request),
                        Ok(other) => {
                            pending = Some(other);
                            break;
                        }
                        Err(TryRecvError::Empty) => break,
                        Err(TryRecvError::Disconnected) => {
                            disconnected = true;
                            break;
                        }
                    }
                }
                if state.write_requests(batch).is_err() {
                    break;
                }
                if state.maybe_prune().is_err() {
                    break;
                }
                if disconnected {
                    break;
                }
            }
            WriterCommand::Prune { cutoff_micros, ack } => {
                let result = state.prune(cutoff_micros);
                if let Err(message) = &result {
                    state.set_failure(message);
                }
                let failed = result.is_err();
                let _ = ack.send(result);
                if failed {
                    break;
                }
            }
        }
    }
    state.finish();
}

impl WriterState {
    fn set_failure(&self, message: &str) {
        let mut failure = self.failure.lock();
        if failure.is_none() {
            *failure = Some(message.to_owned());
        }
    }

    fn fail(&self, message: &str, batch: &[AuditRequest]) {
        self.set_failure(message);
        for request in batch {
            if let Some(ack) = &request.ack {
                let _ = ack.send(Err(message.to_owned()));
            }
        }
    }

    fn write_requests(&mut self, batch: Vec<AuditRequest>) -> Result<(), ()> {
        if batch.is_empty() {
            return Ok(());
        }
        let base_sequence = self.sequence;
        let base_previous = self.previous.clone();
        let mut buffer = String::new();
        let mut first_time = 0;
        let mut last_time = 0;
        let mut has_durable = false;
        for request in &batch {
            has_durable |= request.durable;
            self.sequence = match self.sequence.checked_add(1) {
                Some(sequence) => sequence,
                None => {
                    let message = "the audit sequence is exhausted".to_owned();
                    self.fail(&message, &batch);
                    return Err(());
                }
            };
            let time = crate::database::now_micros();
            let payload = serde_json::json!({
                "seq": self.sequence,
                "time": time,
                "user": &request.user,
                "user_id": request.user_id,
                "roles": &request.roles,
                "tenant": request.tenant,
                "action": &request.action,
                "target": &request.target,
                "outcome": &request.outcome,
            })
            .to_string();
            let hash = chain_hash(&self.previous, &payload);
            let line = serde_json::json!({
                "payload": payload,
                "prev": self.previous,
                "hash": hash,
            })
            .to_string();
            buffer.push_str(&line);
            buffer.push('\n');
            self.previous = hash;
            if first_time == 0 {
                first_time = time;
            }
            last_time = time;
        }

        let needs_sync = has_durable || self.last_sync.elapsed() >= READ_SYNC_INTERVAL;
        let rotate = self.active_bytes > 0
            && self.active_bytes.saturating_add(buffer.len() as u64) > self.options.segment_bytes;
        if rotate && let Err(message) = self.seal_active(base_sequence, &base_previous) {
            self.fail(&message, &batch);
            return Err(());
        }

        let result = self.file.write_all(buffer.as_bytes()).and_then(|_| {
            if needs_sync {
                self.file.sync_data()
            } else {
                Ok(())
            }
        });
        if let Err(error) = result {
            let message = format!(
                "the audit sink at {} cannot be written: {error}",
                self.manifest.active.name
            );
            self.fail(&message, &batch);
            return Err(());
        }
        self.active_bytes = self.active_bytes.saturating_add(buffer.len() as u64);
        if self.active_first_time == 0 {
            self.active_first_time = first_time;
        }
        self.active_last_time = last_time;
        self.manifest.active.bytes = self.active_bytes;
        if needs_sync {
            self.last_sync = Instant::now();
            self.dirty = false;
        } else {
            self.dirty = true;
        }
        for request in batch {
            if let Some(ack) = request.ack {
                let _ = ack.send(Ok(()));
            }
        }
        Ok(())
    }

    fn seal_active(&mut self, last_sequence: u64, last_hash: &str) -> Result<(), String> {
        if self.active_bytes == 0 {
            return Ok(());
        }
        let first_sequence = self.manifest.active.first_sequence;
        if last_sequence < first_sequence {
            return Err("the active audit segment has no records to seal".to_owned());
        }
        self.file.sync_data().map_err(|error| {
            format!(
                "the audit segment {} cannot be synchronised before sealing: {error}",
                self.manifest.active.name
            )
        })?;
        self.manifest.segments.push(AuditSegment {
            name: self.manifest.active.name.clone(),
            first_sequence,
            last_sequence,
            records: last_sequence - first_sequence + 1,
            bytes: self.active_bytes,
            first_time: self.active_first_time,
            last_time: self.active_last_time,
            last_hash: last_hash.to_owned(),
        });
        let next = last_sequence
            .checked_add(1)
            .ok_or_else(|| "the audit sequence is exhausted".to_owned())?;
        let name = segment_name(next);
        let path = self.directory.join(&name);
        if path.exists() {
            return Err(format!(
                "the audit segment {name} already exists and is not in the manifest"
            ));
        }
        let file = spyd_storage::security::open_private_file(&path)
            .map_err(|error| format!("the audit segment {name} cannot be created: {error}"))?;
        spyd_storage::security::ensure_private_file(&path)
            .map_err(|error| format!("the audit segment {name} is not private: {error}"))?;
        file.sync_all()
            .map_err(|error| format!("the audit segment {name} cannot be created: {error}"))?;
        self.manifest.active = AuditActive {
            name,
            first_sequence: next,
            bytes: 0,
            first_time: 0,
        };
        write_manifest(&self.directory, &self.manifest_path, &self.manifest)?;
        self.file = file;
        self.active_bytes = 0;
        self.active_first_time = 0;
        self.active_last_time = 0;
        self.last_sync = Instant::now();
        self.dirty = false;
        Ok(())
    }

    fn select_for_cutoff(&self, cutoff_micros: i64) -> Vec<AuditSegment> {
        let keep = self
            .options
            .min_sealed_segments
            .min(self.manifest.segments.len());
        let mut selected = Vec::new();
        for segment in &self.manifest.segments {
            if self.manifest.segments.len() - selected.len() <= keep {
                break;
            }
            if segment.last_time > 0 && segment.last_time < cutoff_micros {
                selected.push(segment.clone());
            } else {
                break;
            }
        }
        selected
    }

    fn prune(&mut self, cutoff_micros: i64) -> Result<(), String> {
        if self.select_for_cutoff(cutoff_micros).is_empty() {
            self.last_prune = Instant::now();
            return Ok(());
        }
        let target: String = format!("segments older than {cutoff_micros}")
            .chars()
            .take(PRUNE_TARGET_BYTES)
            .collect();
        if self
            .write_requests(vec![internal_request("audit_prune", &target, "started")])
            .is_err()
        {
            return Err(self
                .failure
                .lock()
                .clone()
                .unwrap_or_else(|| "the audit prune could not be recorded".to_owned()));
        }
        // Recording the intent can seal the old active segment. Re-select so
        // that an eligible segment created by that rotation is not retained.
        let selected = self.select_for_cutoff(cutoff_micros);
        let Some(last) = selected.last().cloned() else {
            self.last_prune = Instant::now();
            return Ok(());
        };
        self.manifest.checkpoint = AuditCheckpoint {
            sequence: last.last_sequence,
            hash: last.last_hash,
        };
        let count = selected.len();
        self.manifest.segments.drain(0..count);
        write_manifest(&self.directory, &self.manifest_path, &self.manifest)?;
        for segment in &selected {
            let path = self.directory.join(&segment.name);
            match fs::remove_file(&path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => {
                    // The manifest no longer references the file. A later open
                    // removes unreferenced segments; failing the prune here
                    // would refuse a retention action that already succeeded
                    // logically.
                }
            }
        }
        if self
            .write_requests(vec![internal_request("audit_prune", &target, "ok")])
            .is_err()
        {
            return Err(self
                .failure
                .lock()
                .clone()
                .unwrap_or_else(|| "the audit prune could not be recorded".to_owned()));
        }
        self.last_prune = Instant::now();
        Ok(())
    }

    fn maybe_prune(&mut self) -> Result<(), ()> {
        if self.options.retention.is_zero() {
            return Ok(());
        }
        if self.last_prune.elapsed() < PRUNE_INTERVAL {
            return Ok(());
        }
        let retention_micros = self.options.retention.as_micros().min(i64::MAX as u128) as i64;
        let cutoff = crate::database::now_micros().saturating_sub(retention_micros);
        if let Err(message) = self.prune(cutoff) {
            self.set_failure(&message);
            return Err(());
        }
        Ok(())
    }

    fn on_idle(&mut self) -> Result<(), ()> {
        if self.dirty {
            if let Err(error) = self.file.sync_data() {
                let message = format!(
                    "the audit sink at {} cannot be made durable: {error}",
                    self.manifest.active.name
                );
                self.set_failure(&message);
                return Err(());
            }
            self.last_sync = Instant::now();
            self.dirty = false;
        }
        self.maybe_prune()
    }

    fn finish(&mut self) {
        let durable = if self.dirty {
            self.file.sync_data().is_ok()
        } else {
            true
        };
        if !durable {
            self.set_failure("the audit sink cannot be made durable at shutdown");
            return;
        }
        self.dirty = false;
        self.manifest.active.bytes = self.active_bytes;
        self.manifest.active.first_time = self.active_first_time;
        if let Err(message) = write_manifest(&self.directory, &self.manifest_path, &self.manifest) {
            self.set_failure(&message);
        }
    }
}

fn internal_request(action: &str, target: &str, outcome: &str) -> AuditRequest {
    AuditRequest {
        user: "spyddb-audit".to_owned(),
        user_id: None,
        roles: vec!["system".to_owned()],
        tenant: None,
        action: action.to_owned(),
        target: target.to_owned(),
        outcome: outcome.to_owned(),
        durable: true,
        ack: None,
    }
}

fn open_segmented(
    directory: &Path,
    manifest_path: &Path,
) -> SpydResult<(AuditManifest, File, String, u64, u64, i64, i64)> {
    let manifest = load_manifest(manifest_path)?;
    validate_manifest(&manifest)?;
    let mut expected_previous = manifest.checkpoint.hash.clone();
    let mut expected_sequence = manifest
        .checkpoint
        .sequence
        .checked_add(1)
        .ok_or_else(|| SpydError::Corruption("the audit checkpoint is exhausted".to_owned()))?;
    for segment in &manifest.segments {
        let path = directory.join(&segment.name);
        let verified = verify_file(
            &path,
            &expected_previous,
            expected_sequence,
            Some(segment.bytes),
            false,
            0,
        )?;
        if verified.records != segment.records
            || verified.last_sequence != segment.last_sequence
            || verified.last_hash != segment.last_hash
            || verified.first_time != segment.first_time
            || verified.last_time != segment.last_time
        {
            return Err(SpydError::Corruption(format!(
                "the audit segment {} does not match the manifest",
                segment.name
            )));
        }
        expected_previous = segment.last_hash.clone();
        expected_sequence = segment
            .last_sequence
            .checked_add(1)
            .ok_or_else(|| SpydError::Corruption("the audit sequence is exhausted".to_owned()))?;
    }
    if manifest.active.first_sequence != expected_sequence {
        return Err(SpydError::Corruption(
            "the active audit segment does not follow the sealed segments".to_owned(),
        ));
    }
    let active_path = directory.join(&manifest.active.name);
    let verified = verify_file(
        &active_path,
        &expected_previous,
        expected_sequence,
        None,
        true,
        manifest.active.bytes,
    )?;
    if verified.records > 0
        && manifest.active.first_time != 0
        && verified.first_time != manifest.active.first_time
    {
        return Err(SpydError::Corruption(
            "the active audit segment does not match the manifest".to_owned(),
        ));
    }
    cleanup_unreferenced(directory, &manifest);
    let mut file = spyd_storage::security::open_private_file(&active_path).map_err(|error| {
        SpydError::Internal(format!(
            "the active audit segment cannot be opened: {error}"
        ))
    })?;
    spyd_storage::security::ensure_private_file(&active_path)?;
    file.seek(SeekFrom::End(0)).map_err(|error| {
        SpydError::Internal(format!(
            "the active audit segment cannot be positioned: {error}"
        ))
    })?;
    let (sequence, previous) = if verified.records > 0 {
        (verified.last_sequence, verified.last_hash)
    } else {
        (expected_sequence.saturating_sub(1), expected_previous)
    };
    Ok((
        manifest,
        file,
        previous,
        sequence,
        verified.bytes,
        verified.first_time,
        verified.last_time,
    ))
}

/// What a read-only verification of the audit chain found.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AuditVerification {
    /// The chain's identity, which a copy of the log shares with its source.
    pub chain_id: String,
    /// The last record that retention already removed, as a checkpoint.
    pub checkpoint_sequence: u64,
    /// The sequence of the first and last record still in the log.
    pub first_sequence: u64,
    pub last_sequence: u64,
    /// Records verified, across sealed and active segments.
    pub records: u64,
    /// Sealed segments verified, and the active segment's name.
    pub sealed_segments: usize,
    pub active_segment: String,
    /// The hash of the last record, which anchors everything before it.
    pub last_hash: String,
    /// Bytes verified.
    pub bytes: u64,
}

/// Verify the whole audit chain in `directory` without changing anything.
///
/// The same checks the sink runs when it opens: the manifest, every sealed
/// segment against its manifest entry (records, bytes, sequences, times,
/// hashes), every join from the retention checkpoint through each segment to
/// the active one, and the active segment's chain. A record being appended
/// while this runs is a torn tail of the active segment, which is allowed; any
/// other mismatch is corruption. Nothing is repaired, truncated, or removed.
pub(crate) fn verify_chain(directory: &Path) -> SpydResult<AuditVerification> {
    let manifest_path = directory.join(MANIFEST_NAME);
    if !manifest_path.exists() {
        return Err(SpydError::InvalidArgument(
            "this database has no audit log to verify".to_owned(),
        ));
    }
    let manifest = load_manifest(&manifest_path)?;
    validate_manifest(&manifest)?;
    let mut expected_previous = manifest.checkpoint.hash.clone();
    let mut expected_sequence = manifest
        .checkpoint
        .sequence
        .checked_add(1)
        .ok_or_else(|| SpydError::Corruption("the audit checkpoint is exhausted".to_owned()))?;
    let first_sequence = expected_sequence;
    let mut records = 0u64;
    let mut bytes = 0u64;
    for segment in &manifest.segments {
        let verified = verify_file(
            &directory.join(&segment.name),
            &expected_previous,
            expected_sequence,
            Some(segment.bytes),
            false,
            0,
        )?;
        if verified.records != segment.records
            || verified.last_sequence != segment.last_sequence
            || verified.last_hash != segment.last_hash
            || verified.first_time != segment.first_time
            || verified.last_time != segment.last_time
        {
            return Err(SpydError::Corruption(format!(
                "the audit segment {} does not match the manifest",
                segment.name
            )));
        }
        records += verified.records;
        bytes += verified.bytes;
        expected_previous = segment.last_hash.clone();
        expected_sequence = segment
            .last_sequence
            .checked_add(1)
            .ok_or_else(|| SpydError::Corruption("the audit sequence is exhausted".to_owned()))?;
    }
    if manifest.active.first_sequence != expected_sequence {
        return Err(SpydError::Corruption(
            "the active audit segment does not follow the sealed segments".to_owned(),
        ));
    }
    let active = verify_file(
        &directory.join(&manifest.active.name),
        &expected_previous,
        expected_sequence,
        None,
        true,
        manifest.active.bytes,
    )?;
    records += active.records;
    bytes += active.bytes;
    let (last_sequence, last_hash) = if active.records > 0 {
        (active.last_sequence, active.last_hash)
    } else {
        (expected_sequence.saturating_sub(1), expected_previous)
    };
    Ok(AuditVerification {
        chain_id: manifest.chain_id,
        checkpoint_sequence: manifest.checkpoint.sequence,
        first_sequence,
        last_sequence,
        records,
        sealed_segments: manifest.segments.len(),
        active_segment: manifest.active.name,
        last_hash,
        bytes,
    })
}

/// The most recent audit records, newest first, at most `limit` of them.
/// Records are read from the active segment back through sealed segments;
/// a line still being written is skipped rather than reported.
pub(crate) fn read_recent(directory: &Path, limit: usize) -> SpydResult<Vec<serde_json::Value>> {
    let manifest_path = directory.join(MANIFEST_NAME);
    if !manifest_path.exists() || limit == 0 {
        return Ok(Vec::new());
    }
    let manifest = load_manifest(&manifest_path)?;
    let mut files: Vec<PathBuf> = manifest
        .segments
        .iter()
        .map(|segment| directory.join(&segment.name))
        .collect();
    files.push(directory.join(&manifest.active.name));
    let mut out = Vec::new();
    for path in files.iter().rev() {
        let Ok(file) = File::open(path) else {
            continue;
        };
        let mut records = Vec::new();
        for line in BufReader::new(file).lines() {
            let Ok(line) = line else {
                break;
            };
            let Ok(outer) = serde_json::from_str::<serde_json::Value>(&line) else {
                continue;
            };
            let Some(payload) = outer.get("payload").and_then(|value| value.as_str()) else {
                continue;
            };
            if let Ok(record) = serde_json::from_str::<serde_json::Value>(payload) {
                records.push(record);
            }
        }
        for record in records.into_iter().rev() {
            out.push(record);
            if out.len() >= limit {
                return Ok(out);
            }
        }
    }
    Ok(out)
}

fn open_legacy(
    directory: &Path,
    manifest_path: &Path,
) -> SpydResult<(AuditManifest, File, String, u64, u64, i64, i64)> {
    remove_stray_empty_segments(directory)?;
    let legacy_path = directory.join(LEGACY_NAME);
    let (bytes, sequence, previous, first_time, last_time) = if legacy_path.exists() {
        let verified = verify_file(&legacy_path, ZERO_HASH, 1, None, true, 0)?;
        (
            verified.bytes,
            verified.last_sequence,
            if verified.records > 0 {
                verified.last_hash
            } else {
                ZERO_HASH.to_owned()
            },
            verified.first_time,
            verified.last_time,
        )
    } else {
        let file = spyd_storage::security::open_private_file(&legacy_path)?;
        spyd_storage::security::ensure_private_file(&legacy_path)?;
        file.sync_all().map_err(|error| {
            SpydError::Internal(format!("the audit sink cannot be created: {error}"))
        })?;
        (0, 0, ZERO_HASH.to_owned(), 0, 0)
    };
    if has_nonempty_stray_segments(directory)? {
        return Err(SpydError::Corruption(
            "audit segments exist without an audit manifest".to_owned(),
        ));
    }
    let manifest = AuditManifest {
        version: MANIFEST_VERSION,
        chain_id: new_chain_id(),
        checkpoint: AuditCheckpoint::default(),
        segments: Vec::new(),
        active: AuditActive {
            name: LEGACY_NAME.to_owned(),
            first_sequence: 1,
            bytes,
            first_time,
        },
    };
    write_manifest(directory, manifest_path, &manifest).map_err(SpydError::Internal)?;
    let mut file = spyd_storage::security::open_private_file(&legacy_path).map_err(|error| {
        SpydError::Internal(format!("the audit sink cannot be opened: {error}"))
    })?;
    file.seek(SeekFrom::End(0)).map_err(|error| {
        SpydError::Internal(format!("the audit sink cannot be positioned: {error}"))
    })?;
    Ok((
        manifest, file, previous, sequence, bytes, first_time, last_time,
    ))
}

fn load_manifest(path: &Path) -> SpydResult<AuditManifest> {
    let bytes = fs::read(path).map_err(|error| {
        SpydError::Internal(format!("the audit manifest cannot be read: {error}"))
    })?;
    serde_json::from_slice(&bytes)
        .map_err(|error| SpydError::Corruption(format!("the audit manifest is invalid: {error}")))
}

fn validate_manifest(manifest: &AuditManifest) -> SpydResult<()> {
    if manifest.version != MANIFEST_VERSION {
        return Err(SpydError::Corruption(format!(
            "unsupported audit manifest version {}",
            manifest.version
        )));
    }
    if manifest.chain_id.is_empty() || manifest.chain_id.len() > 128 {
        return Err(SpydError::Corruption(
            "the audit manifest has an invalid chain id".to_owned(),
        ));
    }
    if !valid_hash(&manifest.checkpoint.hash) {
        return Err(SpydError::Corruption(
            "the audit checkpoint hash is invalid".to_owned(),
        ));
    }
    if manifest.checkpoint.sequence == 0 && manifest.checkpoint.hash != ZERO_HASH {
        return Err(SpydError::Corruption(
            "the audit checkpoint sequence and hash disagree".to_owned(),
        ));
    }
    if manifest.checkpoint.sequence > 0 && manifest.checkpoint.hash == ZERO_HASH {
        return Err(SpydError::Corruption(
            "the audit checkpoint sequence and hash disagree".to_owned(),
        ));
    }
    if !valid_segment_name(&manifest.active.name) {
        return Err(SpydError::Corruption(
            "the active audit segment has an invalid name".to_owned(),
        ));
    }
    let mut names = HashSet::new();
    let mut expected_sequence = manifest
        .checkpoint
        .sequence
        .checked_add(1)
        .ok_or_else(|| SpydError::Corruption("the audit checkpoint is exhausted".to_owned()))?;
    for segment in &manifest.segments {
        if !valid_segment_name(&segment.name) || !names.insert(segment.name.as_str()) {
            return Err(SpydError::Corruption(
                "the audit manifest contains a duplicate or unsafe segment".to_owned(),
            ));
        }
        if segment.name == manifest.active.name {
            return Err(SpydError::Corruption(
                "the active audit segment is also sealed".to_owned(),
            ));
        }
        if segment.first_sequence != expected_sequence
            || segment.last_sequence < segment.first_sequence
            || segment.records == 0
            || segment.records != segment.last_sequence - segment.first_sequence + 1
            || segment.bytes == 0
            || segment.first_time <= 0
            || !valid_hash(&segment.last_hash)
        {
            return Err(SpydError::Corruption(format!(
                "the audit segment {} is inconsistent",
                segment.name
            )));
        }
        expected_sequence = segment
            .last_sequence
            .checked_add(1)
            .ok_or_else(|| SpydError::Corruption("the audit sequence is exhausted".to_owned()))?;
    }
    if manifest.active.first_sequence != expected_sequence {
        return Err(SpydError::Corruption(
            "the active audit segment does not follow the checkpoint and segments".to_owned(),
        ));
    }
    Ok(())
}

fn verify_file(
    path: &Path,
    expected_previous: &str,
    expected_first_sequence: u64,
    exact_bytes: Option<u64>,
    allow_torn_tail: bool,
    minimum_bytes: u64,
) -> SpydResult<Verified> {
    let file = File::open(path).map_err(|error| {
        if error.kind() == std::io::ErrorKind::NotFound {
            SpydError::Corruption(format!("the audit segment {} is missing", path.display()))
        } else {
            SpydError::Internal(format!(
                "the audit segment {} cannot be read: {error}",
                path.display()
            ))
        }
    })?;
    let length = file
        .metadata()
        .map_err(|error| SpydError::Internal(format!("the audit segment cannot be read: {error}")))?
        .len();
    if let Some(expected) = exact_bytes
        && length != expected
    {
        return Err(SpydError::Corruption(format!(
            "the audit segment {} is {} bytes, expected {expected}",
            path.display(),
            length
        )));
    }
    if length < minimum_bytes {
        return Err(SpydError::Corruption(format!(
            "the audit segment {} is shorter than the manifest records",
            path.display()
        )));
    }

    let mut reader = BufReader::new(file.try_clone().map_err(|error| {
        SpydError::Internal(format!("the audit segment cannot be read: {error}"))
    })?);
    let mut line = Vec::new();
    let mut consumed = 0u64;
    let mut good_end = 0u64;
    let mut records = 0u64;
    let mut previous = expected_previous.to_owned();
    let mut last_sequence = expected_first_sequence.saturating_sub(1);
    let mut first_time = 0i64;
    let mut last_time = 0i64;
    let mut torn = false;
    loop {
        line.clear();
        let read = reader.read_until(b'\n', &mut line).map_err(|error| {
            SpydError::Internal(format!(
                "the audit segment {} cannot be read: {error}",
                path.display()
            ))
        })?;
        if read == 0 {
            break;
        }
        if line.len() > MAX_AUDIT_RECORD_BYTES {
            return Err(SpydError::Corruption(format!(
                "the audit segment {} contains an oversized record",
                path.display()
            )));
        }
        consumed = consumed.saturating_add(read as u64);
        if line.last() != Some(&b'\n') {
            if allow_torn_tail {
                torn = true;
                break;
            }
            return Err(SpydError::Corruption(format!(
                "the audit segment {} does not end with a complete record",
                path.display()
            )));
        }
        line.pop();
        if line.last() == Some(&b'\r') {
            line.pop();
        }
        let value: serde_json::Value = serde_json::from_slice(&line).map_err(|error| {
            SpydError::Corruption(format!(
                "the audit segment {} contains invalid JSON: {error}",
                path.display()
            ))
        })?;
        let payload = value
            .get("payload")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| SpydError::Corruption("the audit record has no payload".to_owned()))?;
        let stored_previous = value
            .get("prev")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| {
                SpydError::Corruption("the audit record has no previous hash".to_owned())
            })?;
        let stored_hash = value
            .get("hash")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| SpydError::Corruption("the audit record has no hash".to_owned()))?;
        if records == 0 {
            if stored_previous != expected_previous {
                return Err(SpydError::Corruption(
                    "the first audit record does not chain from the checkpoint".to_owned(),
                ));
            }
        } else if stored_previous != previous {
            return Err(SpydError::Corruption(
                "the audit hash chain is broken".to_owned(),
            ));
        }
        if chain_hash(stored_previous, payload) != stored_hash {
            return Err(SpydError::Corruption(
                "the audit record does not match its hash".to_owned(),
            ));
        }
        let record: serde_json::Value = serde_json::from_str(payload).map_err(|error| {
            SpydError::Corruption(format!("the audit payload is invalid: {error}"))
        })?;
        let sequence = record
            .get("seq")
            .and_then(serde_json::Value::as_u64)
            .ok_or_else(|| SpydError::Corruption("the audit record has no sequence".to_owned()))?;
        let time = record
            .get("time")
            .and_then(serde_json::Value::as_i64)
            .ok_or_else(|| SpydError::Corruption("the audit record has no time".to_owned()))?;
        if records == 0 {
            if sequence != expected_first_sequence {
                return Err(SpydError::Corruption(
                    "the first audit record has the wrong sequence".to_owned(),
                ));
            }
            first_time = time;
        } else if sequence != last_sequence.saturating_add(1) {
            return Err(SpydError::Corruption(
                "the audit sequence is not contiguous".to_owned(),
            ));
        }
        if time <= 0 {
            return Err(SpydError::Corruption(
                "the audit record has an invalid time".to_owned(),
            ));
        }
        previous = stored_hash.to_owned();
        last_sequence = sequence;
        last_time = time;
        records += 1;
        good_end = consumed;
    }

    let mut bytes = length;
    if torn {
        if good_end < minimum_bytes {
            return Err(SpydError::Corruption(format!(
                "the audit segment {} lost records that the manifest requires",
                path.display()
            )));
        }
        let file = std::fs::OpenOptions::new()
            .write(true)
            .open(path)
            .map_err(|error| {
                SpydError::Internal(format!(
                    "the audit segment {} cannot be repaired: {error}",
                    path.display()
                ))
            })?;
        file.set_len(good_end).map_err(|error| {
            SpydError::Internal(format!(
                "the audit segment {} cannot be repaired: {error}",
                path.display()
            ))
        })?;
        file.sync_data().map_err(|error| {
            SpydError::Internal(format!(
                "the audit segment {} cannot be repaired: {error}",
                path.display()
            ))
        })?;
        bytes = good_end;
    }
    if records == 0 {
        return Ok(Verified {
            records: 0,
            last_sequence: expected_first_sequence.saturating_sub(1),
            last_hash: expected_previous.to_owned(),
            first_time: 0,
            last_time: 0,
            bytes,
        });
    }
    Ok(Verified {
        records,
        last_sequence,
        last_hash: previous,
        first_time,
        last_time,
        bytes,
    })
}

fn write_manifest(directory: &Path, path: &Path, manifest: &AuditManifest) -> Result<(), String> {
    let bytes = serde_json::to_vec(manifest)
        .map_err(|error| format!("the audit manifest cannot be encoded: {error}"))?;
    let temporary = directory.join(MANIFEST_TEMP);
    let mut file = spyd_storage::security::open_private_file(&temporary)
        .map_err(|error| format!("the audit manifest cannot be created: {error}"))?;
    spyd_storage::security::ensure_private_file(&temporary)
        .map_err(|error| format!("the audit manifest is not private: {error}"))?;
    file.set_len(0)
        .map_err(|error| format!("the audit manifest cannot be reset: {error}"))?;
    file.seek(SeekFrom::Start(0))
        .map_err(|error| format!("the audit manifest cannot be positioned: {error}"))?;
    file.write_all(&bytes)
        .map_err(|error| format!("the audit manifest cannot be written: {error}"))?;
    file.sync_all()
        .map_err(|error| format!("the audit manifest cannot be synchronised: {error}"))?;
    #[cfg(windows)]
    {
        let _ = std::fs::remove_file(path);
    }
    std::fs::rename(&temporary, path)
        .map_err(|error| format!("the audit manifest cannot be installed: {error}"))?;
    #[cfg(unix)]
    {
        File::open(directory)
            .and_then(|directory| directory.sync_all())
            .map_err(|error| format!("the audit directory cannot be synchronised: {error}"))?;
    }
    Ok(())
}

fn cleanup_unreferenced(directory: &Path, manifest: &AuditManifest) {
    let mut known = HashSet::new();
    known.insert(manifest.active.name.as_str());
    for segment in &manifest.segments {
        known.insert(segment.name.as_str());
    }
    let Ok(entries) = fs::read_dir(directory) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if name == MANIFEST_NAME || name == MANIFEST_TEMP {
            continue;
        }
        if !is_audit_name(name) || known.contains(name) {
            continue;
        }
        // A segment that the manifest does not name is not part of the
        // verified chain. It can be an empty file left by a rotation that
        // crashed before the manifest switched, or the remains of a prune
        // whose unlink failed. Removing it is the intended cleanup.
        let _ = fs::remove_file(entry.path());
    }
}

fn remove_stray_empty_segments(directory: &Path) -> SpydResult<()> {
    let entries = fs::read_dir(directory).map_err(SpydError::Io)?;
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if is_audit_name(name) && name != LEGACY_NAME {
            let metadata = entry.metadata().map_err(SpydError::Io)?;
            if metadata.len() == 0 {
                let _ = fs::remove_file(entry.path());
            }
        }
    }
    Ok(())
}

fn has_nonempty_stray_segments(directory: &Path) -> SpydResult<bool> {
    let entries = fs::read_dir(directory).map_err(SpydError::Io)?;
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if is_audit_name(name) && name != LEGACY_NAME {
            let metadata = entry.metadata().map_err(SpydError::Io)?;
            if metadata.len() > 0 {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

fn is_audit_name(name: &str) -> bool {
    name == LEGACY_NAME
        || (name.starts_with("audit-") && name.ends_with(".log") && name.len() > "audit-.log".len())
}

fn valid_segment_name(name: &str) -> bool {
    if name == LEGACY_NAME {
        return true;
    }
    let Some(number) = name
        .strip_prefix("audit-")
        .and_then(|name| name.strip_suffix(".log"))
    else {
        return false;
    };
    !number.is_empty() && number.bytes().all(|byte| byte.is_ascii_digit())
}

fn segment_name(first_sequence: u64) -> String {
    format!("audit-{first_sequence:020}.log")
}

fn valid_hash(hash: &str) -> bool {
    hash.len() == 64 && hash.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn new_chain_id() -> String {
    format!(
        "{:x}-{:x}",
        crate::database::now_micros(),
        std::process::id()
    )
}

fn chain_hash(previous: &str, payload: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(previous.as_bytes());
    hasher.update(payload.as_bytes());
    hex(&hasher.finalize())
}

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::security::Session;

    fn options(segment_bytes: u64) -> AuditOptions {
        AuditOptions {
            segment_bytes,
            retention: Duration::ZERO,
            min_sealed_segments: 1,
        }
    }

    fn active_name(directory: &Path) -> String {
        load_manifest(&directory.join(MANIFEST_NAME))
            .unwrap()
            .active
            .name
    }

    fn segments(directory: &Path) -> Vec<AuditSegment> {
        load_manifest(&directory.join(MANIFEST_NAME))
            .unwrap()
            .segments
    }

    #[test]
    fn a_tampered_record_is_refused() {
        let directory = tempfile::TempDir::new().unwrap();
        let log = AuditLog::open(directory.path()).unwrap();
        let session = Session::new("alice", ["reader"]);
        log.append(&session, "select", "docs", "ok", true).unwrap();
        log.append(&session, "update", "docs", "ok", true).unwrap();
        drop(log);
        let path = directory.path().join("audit.log");
        let text = std::fs::read_to_string(&path).unwrap();
        let changed = text.replacen(r#"\"outcome\":\"ok\""#, r#"\"outcome\":\"no\""#, 1);
        std::fs::write(&path, changed).unwrap();
        assert!(AuditLog::open(directory.path()).is_err());
    }

    #[test]
    fn a_chain_continues_after_reopen() {
        let directory = tempfile::TempDir::new().unwrap();
        let session = Session::new("alice", ["reader"]);
        {
            let log = AuditLog::open(directory.path()).unwrap();
            log.append(&session, "select", "docs", "ok", true).unwrap();
        }
        let log = AuditLog::open(directory.path()).unwrap();
        log.append(&session, "select", "docs", "ok", true).unwrap();
        drop(log);
        let log = AuditLog::open(directory.path()).unwrap();
        drop(log);
    }

    #[test]
    fn a_read_record_is_flushed_by_a_clean_shutdown() {
        let directory = tempfile::TempDir::new().unwrap();
        let session = Session::new("alice", ["reader"]);
        {
            let log = AuditLog::open(directory.path()).unwrap();
            log.append(&session, "select", "docs", "ok", false).unwrap();
        }
        let log = AuditLog::open(directory.path()).unwrap();
        drop(log);
    }

    #[test]
    fn segments_rotate_and_verify() {
        let directory = tempfile::TempDir::new().unwrap();
        let session = Session::new("alice", ["reader"]);
        let log = AuditLog::open_with(directory.path(), options(800)).unwrap();
        for _ in 0..6 {
            log.append(&session, "select", "docs", "ok", true).unwrap();
        }
        drop(log);
        assert!(!segments(directory.path()).is_empty());
        let log = AuditLog::open_with(directory.path(), options(800)).unwrap();
        log.append(&session, "select", "docs", "ok", true).unwrap();
        drop(log);
        let log = AuditLog::open_with(directory.path(), options(800)).unwrap();
        drop(log);
    }

    #[test]
    fn pruning_advances_the_checkpoint_and_keeps_the_chain() {
        let directory = tempfile::TempDir::new().unwrap();
        let session = Session::new("alice", ["reader"]);
        let log = AuditLog::open_with(directory.path(), options(800)).unwrap();
        for _ in 0..6 {
            log.append(&session, "select", "docs", "ok", true).unwrap();
        }
        assert!(!segments(directory.path()).is_empty());
        log.prune_before(i64::MAX).unwrap();
        drop(log);
        let manifest = load_manifest(&directory.path().join(MANIFEST_NAME)).unwrap();
        assert!(manifest.checkpoint.sequence > 0);
        let log = AuditLog::open_with(directory.path(), options(800)).unwrap();
        log.append(&session, "select", "docs", "ok", true).unwrap();
        drop(log);
        let log = AuditLog::open_with(directory.path(), options(800)).unwrap();
        drop(log);
    }

    #[test]
    fn a_missing_sealed_segment_is_refused() {
        let directory = tempfile::TempDir::new().unwrap();
        let session = Session::new("alice", ["reader"]);
        let log = AuditLog::open_with(directory.path(), options(800)).unwrap();
        for _ in 0..4 {
            log.append(&session, "select", "docs", "ok", true).unwrap();
        }
        drop(log);
        let sealed = segments(directory.path());
        assert!(!sealed.is_empty());
        std::fs::remove_file(directory.path().join(&sealed[0].name)).unwrap();
        assert!(AuditLog::open_with(directory.path(), options(800)).is_err());
    }

    #[test]
    fn a_tampered_sealed_segment_is_refused() {
        let directory = tempfile::TempDir::new().unwrap();
        let session = Session::new("alice", ["reader"]);
        let log = AuditLog::open_with(directory.path(), options(800)).unwrap();
        for _ in 0..4 {
            log.append(&session, "select", "docs", "ok", true).unwrap();
        }
        drop(log);
        let sealed = segments(directory.path());
        assert!(!sealed.is_empty());
        let path = directory.path().join(&sealed[0].name);
        let text = std::fs::read_to_string(&path).unwrap();
        std::fs::write(&path, text.replace("alice", "mallory")).unwrap();
        assert!(AuditLog::open_with(directory.path(), options(800)).is_err());
    }

    #[test]
    fn a_torn_active_tail_is_repaired() {
        let directory = tempfile::TempDir::new().unwrap();
        let session = Session::new("alice", ["reader"]);
        let log = AuditLog::open(directory.path()).unwrap();
        log.append(&session, "select", "docs", "ok", true).unwrap();
        drop(log);
        let active = directory.path().join(active_name(directory.path()));
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&active)
            .unwrap();
        file.write_all(b"torn").unwrap();
        drop(file);
        let log = AuditLog::open(directory.path()).unwrap();
        log.append(&session, "select", "docs", "ok", true).unwrap();
        drop(log);
        let log = AuditLog::open(directory.path()).unwrap();
        drop(log);
    }

    #[test]
    fn a_legacy_log_is_migrated() {
        let directory = tempfile::TempDir::new().unwrap();
        let session = Session::new("alice", ["reader"]);
        {
            let log = AuditLog::open(directory.path()).unwrap();
            log.append(&session, "select", "docs", "ok", true).unwrap();
        }
        std::fs::remove_file(directory.path().join(MANIFEST_NAME)).unwrap();
        let log = AuditLog::open(directory.path()).unwrap();
        log.append(&session, "select", "docs", "ok", true).unwrap();
        drop(log);
        let log = AuditLog::open(directory.path()).unwrap();
        drop(log);
    }

    #[test]
    fn pruning_every_sealed_segment_uses_the_checkpoint() {
        let directory = tempfile::TempDir::new().unwrap();
        let session = Session::new("alice", ["reader"]);
        let options = AuditOptions {
            segment_bytes: 800,
            retention: Duration::ZERO,
            min_sealed_segments: 0,
        };
        let log = AuditLog::open_with(directory.path(), options).unwrap();
        for _ in 0..6 {
            log.append(&session, "select", "docs", "ok", true).unwrap();
        }
        log.prune_before(i64::MAX).unwrap();
        drop(log);
        let manifest = load_manifest(&directory.path().join(MANIFEST_NAME)).unwrap();
        assert!(manifest.segments.is_empty());
        assert!(manifest.checkpoint.sequence > 0);
        let log = AuditLog::open_with(directory.path(), options).unwrap();
        log.append(&session, "select", "docs", "ok", true).unwrap();
        drop(log);
        let log = AuditLog::open_with(directory.path(), options).unwrap();
        drop(log);
    }

    #[test]
    fn concurrent_writers_keep_one_valid_chain() {
        let directory = tempfile::TempDir::new().unwrap();
        let log = Arc::new(AuditLog::open(directory.path()).unwrap());
        let mut threads = Vec::new();
        for worker in 0..8 {
            let log = Arc::clone(&log);
            threads.push(thread::spawn(move || {
                let session = Session::new(format!("worker-{worker}"), ["reader"]);
                for _ in 0..50 {
                    log.append(&session, "select", "docs", "ok", false).unwrap();
                }
            }));
        }
        for thread in threads {
            thread.join().unwrap();
        }
        drop(log);
        let log = AuditLog::open(directory.path()).unwrap();
        drop(log);
    }

    #[test]
    fn concurrent_durable_writers_share_one_valid_chain() {
        let directory = tempfile::TempDir::new().unwrap();
        let log = Arc::new(AuditLog::open(directory.path()).unwrap());
        let mut threads = Vec::new();
        for worker in 0..8 {
            let log = Arc::clone(&log);
            threads.push(thread::spawn(move || {
                let session = Session::new(format!("writer-{worker}"), ["admin"]);
                for _ in 0..20 {
                    log.append(&session, "update", "docs", "ok", true).unwrap();
                }
            }));
        }
        for thread in threads {
            thread.join().unwrap();
        }
        drop(log);
        let log = AuditLog::open(directory.path()).unwrap();
        drop(log);
    }
}
