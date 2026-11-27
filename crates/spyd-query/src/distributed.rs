//! Two-phase commit across the databases one server holds.
//!
//! # The problem
//!
//! A transaction that writes to two databases cannot be one atomic write: each
//! database has its own log and its own clock, and committing them one after
//! the other leaves a window in which the first is durable and the second is
//! not. If the process stops in that window, half the transaction happened and
//! nothing in the data says which half.
//!
//! # The protocol
//!
//! Two phase commit, with the decision durable before any participant changes a
//! row:
//!
//! 1. **Prepare.** A participant's transaction becomes a [`PreparedIntent`]: the
//!    writes it would make, the keys it read, and the snapshot it read at. The
//!    intent is written to that participant's own store under
//!    [`intent_key`]. Nothing a reader can see has changed.
//! 2. **Decide.** One [`DecisionRecord`] is written to every participant naming
//!    the answer. This is the commit point: after it is durable the transaction
//!    *will* be applied, even if the process stops immediately afterwards.
//! 3. **Apply.** Each participant applies its intent, conflict-checked against
//!    the snapshot the intent was prepared with, then deletes the intent.
//!
//! A participant that cannot prepare makes the transaction abort: the intents
//! already written are deleted and an abort decision is recorded, so no row has
//! changed anywhere.
//!
//! # Recovery
//!
//! [`recover`] reads the intents in a database. An intent whose transaction has
//! a **commit** decision is applied; one with no decision, or an abort, is
//! deleted. That rule is what makes the protocol safe: a commit decision is
//! written only after every prepare succeeded, so an intent with no decision
//! can never have been reported to a client as committed.
//!
//! # What this is, and is not
//!
//! A coordinator over the databases **of one server process**, which is where a
//! multi-database write can actually happen here: a pgwire session names one
//! database and a statement cannot span two. It is not a coordinator over
//! several servers, because that needs the decision record to live in a log
//! every server can read — which is what the replication layer provides and
//! what `P1-17` tracks. The protocol is the same one such a coordinator uses;
//! what is missing is where the record lives, and that is said rather than
//! simulated.

use std::sync::Arc;

use spyd_core::{SpydError, SpydResult};
use spyd_storage::BatchOperation;

use crate::database::Database;

/// The namespace of a prepared intent and of a decision record.
///
/// Its own namespace, not a data key: an intent is a plain durable write. It
/// must not be versioned, must not be visible to a reader, and must not join
/// the serialization graph until it is applied.
pub const PREPARED_NAMESPACE: u8 = 0x03;

const INTENT_MAGIC_V2: &[u8; 8] = b"SPYDPI02";
const INTENT_MAGIC_V3: &[u8; 8] = b"SPYDPI03";

/// Where the coordinator of a prepared transaction runs.
///
/// It decides what a participant may do with an undecided intent after a
/// restart. A coordinator in this process died with the process, so it never
/// reported a commit and the intent can be dropped. A remote coordinator may
/// already have decided to commit, so the participant must keep the intent and
/// its locks until that coordinator (or its standby) tells it the decision.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum IntentOrigin {
    /// The coordinator runs in the participant's own process.
    #[default]
    Local,
    /// The coordinator runs elsewhere and reaches this participant over the
    /// network.
    Remote,
}

/// The writes a participant is ready to make, and what it read to decide.
#[derive(Debug, Clone, PartialEq)]
pub struct PreparedIntent {
    /// Who prepared it, for a message.
    pub participant: String,
    /// The operations, in the order the transaction made them.
    pub operations: Vec<BatchOperation>,
    /// The keys the transaction read, for the conflict check at apply time.
    pub reads: Vec<Vec<u8>>,
    /// The commit sequence the transaction read at.
    pub snapshot: u64,
    /// Whether this prepared transaction altered the catalog (transactional DDL).
    pub catalog_changed: bool,
    /// The catalog generation captured when the transaction began.
    pub base_catalog_generation: u64,
    /// Encoded catalog snapshot entries when `catalog_changed` is true.
    pub catalog_snapshot: Option<Vec<u8>>,
    /// The key ranges the transaction scanned, as `[start, end)`. A write
    /// into one of them after the snapshot would change what the scan saw.
    pub ranges: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    /// Where the coordinator runs.
    pub origin: IntentOrigin,
}

/// Encode catalog snapshot `Put` operations into a deterministic byte blob for 2PC DDL.
pub fn encode_catalog_snapshot(operations: &[BatchOperation]) -> SpydResult<Vec<u8>> {
    let mut out = Vec::new();
    out.extend_from_slice(&(operations.len() as u32).to_be_bytes());
    for operation in operations {
        let BatchOperation::Put { key, value } = operation else {
            return Err(SpydError::Internal(
                "a catalog snapshot contains a deletion".to_owned(),
            ));
        };
        out.extend_from_slice(&(key.len() as u32).to_be_bytes());
        out.extend_from_slice(key);
        out.extend_from_slice(&(value.len() as u32).to_be_bytes());
        out.extend_from_slice(value);
    }
    Ok(out)
}

/// Decode catalog snapshot entries written by [`encode_catalog_snapshot`].
pub fn decode_catalog_snapshot(mut bytes: &[u8]) -> SpydResult<Vec<(Vec<u8>, Vec<u8>)>> {
    let count = read_number(&mut bytes, 4)? as usize;
    if count > bytes.len() {
        return Err(corrupt("a prepared catalog snapshot count is truncated"));
    }
    let mut entries = Vec::with_capacity(count);
    for _ in 0..count {
        let klen = read_number(&mut bytes, 4)? as usize;
        let key = read_bytes(&mut bytes, klen)?;
        let vlen = read_number(&mut bytes, 4)? as usize;
        let value = read_bytes(&mut bytes, vlen)?;
        entries.push((key, value));
    }
    if !bytes.is_empty() {
        return Err(corrupt("a prepared catalog snapshot has trailing bytes"));
    }
    Ok(entries)
}

impl PreparedIntent {
    /// The record as bytes (V3 envelope: the V2 fields, the scanned ranges,
    /// and the origin of the coordinator).
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(INTENT_MAGIC_V3);
        let name = self.participant.as_bytes();
        out.extend_from_slice(&(name.len() as u32).to_be_bytes());
        out.extend_from_slice(name);
        out.extend_from_slice(&self.snapshot.to_be_bytes());
        out.extend_from_slice(&(self.operations.len() as u32).to_be_bytes());
        for operation in &self.operations {
            match operation {
                BatchOperation::Put { key, value } => {
                    out.push(1);
                    out.extend_from_slice(&(key.len() as u32).to_be_bytes());
                    out.extend_from_slice(key);
                    out.extend_from_slice(&(value.len() as u32).to_be_bytes());
                    out.extend_from_slice(value);
                }
                BatchOperation::Delete { key } => {
                    out.push(0);
                    out.extend_from_slice(&(key.len() as u32).to_be_bytes());
                    out.extend_from_slice(key);
                }
            }
        }
        out.extend_from_slice(&(self.reads.len() as u32).to_be_bytes());
        for read in &self.reads {
            out.extend_from_slice(&(read.len() as u32).to_be_bytes());
            out.extend_from_slice(read);
        }
        out.push(u8::from(self.catalog_changed));
        out.extend_from_slice(&self.base_catalog_generation.to_be_bytes());
        match &self.catalog_snapshot {
            Some(snapshot) => {
                out.push(1);
                out.extend_from_slice(&(snapshot.len() as u32).to_be_bytes());
                out.extend_from_slice(snapshot);
            }
            None => out.push(0),
        }
        out.extend_from_slice(&(self.ranges.len() as u32).to_be_bytes());
        for (start, end) in &self.ranges {
            out.extend_from_slice(&(start.len() as u32).to_be_bytes());
            out.extend_from_slice(start);
            match end {
                Some(end) => {
                    out.push(1);
                    out.extend_from_slice(&(end.len() as u32).to_be_bytes());
                    out.extend_from_slice(end);
                }
                None => out.push(0),
            }
        }
        out.push(match self.origin {
            IntentOrigin::Local => 0,
            IntentOrigin::Remote => 1,
        });
        out
    }

    /// The footprint that the participant locks while the intent is prepared.
    pub(crate) fn footprint(&self) -> crate::versioned::PreparedFootprint {
        crate::versioned::PreparedFootprint {
            writes: self
                .operations
                .iter()
                .map(|operation| match operation {
                    BatchOperation::Put { key, .. } | BatchOperation::Delete { key } => key.clone(),
                })
                .collect(),
            reads: self.reads.iter().cloned().collect(),
            ranges: self.ranges.clone(),
            catalog: self.catalog_changed,
        }
    }

    /// Whether `bytes` is an intent this engine can apply (any binary format).
    pub fn is_binary(bytes: &[u8]) -> bool {
        bytes.starts_with(INTENT_MAGIC_V3) || bytes.starts_with(INTENT_MAGIC_V2)
    }

    /// Read a record written by [`PreparedIntent::encode`] (V3, V2, or the
    /// legacy V1 layout).
    pub fn decode(mut bytes: &[u8]) -> SpydResult<PreparedIntent> {
        let is_v3 = bytes.starts_with(INTENT_MAGIC_V3);
        let is_v2 = is_v3 || bytes.starts_with(INTENT_MAGIC_V2);
        if is_v2 {
            bytes = &bytes[INTENT_MAGIC_V2.len()..];
        }
        let participant = read_text(&mut bytes, 4)?;
        let snapshot = read_number(&mut bytes, 8)?;
        let count = read_number(&mut bytes, 4)? as usize;
        if count > bytes.len() {
            return Err(corrupt(
                "a prepared intent operation count is out of bounds",
            ));
        }
        let mut operations = Vec::with_capacity(count);
        for _ in 0..count {
            let tag = read_bytes(&mut bytes, 1)?[0];
            let key_length = read_number(&mut bytes, 4)? as usize;
            let key = read_bytes(&mut bytes, key_length)?;
            match tag {
                1 => {
                    let value_length = read_number(&mut bytes, 4)? as usize;
                    let value = read_bytes(&mut bytes, value_length)?;
                    operations.push(BatchOperation::Put { key, value });
                }
                0 => operations.push(BatchOperation::Delete { key }),
                other => {
                    return Err(corrupt(format!(
                        "a prepared intent holds operation {other}"
                    )));
                }
            }
        }
        let read_count = read_number(&mut bytes, 4)? as usize;
        if read_count > bytes.len() {
            return Err(corrupt("a prepared intent read count is out of bounds"));
        }
        let mut reads = Vec::with_capacity(read_count);
        for _ in 0..read_count {
            let length = read_number(&mut bytes, 4)? as usize;
            reads.push(read_bytes(&mut bytes, length)?);
        }
        let (catalog_changed, base_catalog_generation, catalog_snapshot) = if is_v2 {
            let changed = read_bytes(&mut bytes, 1)?[0] != 0;
            let generation = read_number(&mut bytes, 8)?;
            let has_snap = read_bytes(&mut bytes, 1)?[0];
            let snap = match has_snap {
                0 => None,
                1 => {
                    let slen = read_number(&mut bytes, 4)? as usize;
                    Some(read_bytes(&mut bytes, slen)?)
                }
                other => {
                    return Err(corrupt(format!(
                        "a prepared intent holds invalid catalog snapshot tag {other}"
                    )));
                }
            };
            (changed, generation, snap)
        } else {
            (false, 0, None)
        };
        let (ranges, origin) = if is_v3 {
            let range_count = read_number(&mut bytes, 4)? as usize;
            if range_count > bytes.len() {
                return Err(corrupt("a prepared intent range count is out of bounds"));
            }
            let mut ranges = Vec::with_capacity(range_count);
            for _ in 0..range_count {
                let start_length = read_number(&mut bytes, 4)? as usize;
                let start = read_bytes(&mut bytes, start_length)?;
                let end = match read_bytes(&mut bytes, 1)?[0] {
                    0 => None,
                    1 => {
                        let end_length = read_number(&mut bytes, 4)? as usize;
                        Some(read_bytes(&mut bytes, end_length)?)
                    }
                    other => {
                        return Err(corrupt(format!(
                            "a prepared intent holds invalid range tag {other}"
                        )));
                    }
                };
                ranges.push((start, end));
            }
            let origin = match read_bytes(&mut bytes, 1)?[0] {
                0 => IntentOrigin::Local,
                1 => IntentOrigin::Remote,
                other => {
                    return Err(corrupt(format!(
                        "a prepared intent holds invalid origin {other}"
                    )));
                }
            };
            (ranges, origin)
        } else {
            (Vec::new(), IntentOrigin::Local)
        };
        if !bytes.is_empty() {
            return Err(corrupt("a prepared intent has trailing bytes"));
        }
        Ok(PreparedIntent {
            participant,
            operations,
            reads,
            snapshot,
            catalog_changed,
            base_catalog_generation,
            catalog_snapshot,
            ranges,
            origin,
        })
    }
}

/// What the coordinator decided.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    /// Every participant prepared, so every one will apply.
    Commit,
    /// A participant could not prepare, so none will apply.
    Abort { reason: String },
}

/// The one durable record that settles a distributed transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecisionRecord {
    /// The transaction this settles.
    pub transaction: u64,
    /// The participants, by name.
    pub participants: Vec<String>,
    /// The answer.
    pub decision: Decision,
}

impl DecisionRecord {
    /// The record as bytes.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&self.transaction.to_be_bytes());
        let (tag, reason) = match &self.decision {
            Decision::Commit => (1u8, ""),
            Decision::Abort { reason } => (0u8, reason.as_str()),
        };
        out.push(tag);
        out.extend_from_slice(&(reason.len() as u32).to_be_bytes());
        out.extend_from_slice(reason.as_bytes());
        out.extend_from_slice(&(self.participants.len() as u32).to_be_bytes());
        for participant in &self.participants {
            let bytes = participant.as_bytes();
            out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
            out.extend_from_slice(bytes);
        }
        out
    }

    /// Read a record written by [`DecisionRecord::encode`].
    pub fn decode(mut bytes: &[u8]) -> SpydResult<DecisionRecord> {
        let transaction = read_number(&mut bytes, 8)?;
        let tag = read_bytes(&mut bytes, 1)?[0];
        let reason = read_text(&mut bytes, 4)?;
        let count = read_number(&mut bytes, 4)? as usize;
        let mut participants = Vec::with_capacity(count);
        for _ in 0..count {
            participants.push(read_text(&mut bytes, 4)?);
        }
        if !bytes.is_empty() {
            return Err(corrupt("a decision record has trailing bytes"));
        }
        Ok(DecisionRecord {
            transaction,
            participants,
            decision: if tag == 1 {
                Decision::Commit
            } else {
                Decision::Abort { reason }
            },
        })
    }
}

/// One participant: a database and the name a message calls it by.
#[derive(Clone)]
pub struct Participant {
    /// The name a message and a decision use.
    pub name: String,
    /// The database.
    pub database: Arc<Database>,
}

impl Participant {
    /// A participant called `name`.
    pub fn new(name: impl Into<String>, database: Arc<Database>) -> Participant {
        Participant {
            name: name.into(),
            database,
        }
    }
}

/// Commit `intents` across `participants`, all in this process.
///
/// Phase one prepares every intent: each participant validates its footprint
/// against its snapshot, persists the intent, and locks the footprint. Any
/// failure aborts every participant, and nothing becomes visible anywhere.
/// Phase two writes the commit decision to every participant; from the first
/// durable commit decision on, the transaction is committed and is never
/// aborted. Phase three applies each intent atomically with its decision.
/// A participant that cannot apply yet keeps its intent locked, and
/// [`recover`] applies it when that database next opens.
///
/// `participants` names the databases the intents belong to. An intent whose
/// participant is not in the list is refused, because a write nobody agreed
/// to apply must not be applied.
pub fn commit(
    participants: &[Participant],
    transaction: u64,
    intents: Vec<PreparedIntent>,
) -> SpydResult<()> {
    for intent in &intents {
        if !participants
            .iter()
            .any(|one| one.name == intent.participant)
        {
            return Err(SpydError::InvalidArgument(format!(
                "the intent of `{}` has no participant; the participants are {}",
                intent.participant,
                names(participants)
            )));
        }
    }
    let names_in_decision: Vec<String> = intents
        .iter()
        .map(|intent| intent.participant.clone())
        .collect();
    let owner = |intent: &PreparedIntent| {
        participants
            .iter()
            .find(|one| one.name == intent.participant)
            .expect("the participants were checked above")
    };

    // Phase one: prepare and lock everywhere, or abort everywhere.
    let mut prepared: Vec<&Participant> = Vec::new();
    for intent in &intents {
        let participant = owner(intent);
        let mut local = intent.clone();
        local.origin = IntentOrigin::Local;
        if let Err(error) = participant
            .database
            .prepare_distributed(transaction, &local)
        {
            abort(
                participants,
                transaction,
                &names_in_decision,
                &error.to_string(),
            );
            return Err(error);
        }
        prepared.push(participant);
    }

    // Phase two: the decision. The first durable commit decision commits the
    // transaction; a failure before it aborts, a failure after it does not.
    let record = DecisionRecord {
        transaction,
        participants: names_in_decision.clone(),
        decision: Decision::Commit,
    };
    let mut decided = false;
    let mut pending: Option<String> = None;
    for participant in &prepared {
        match participant
            .database
            .decide_distributed(transaction, &record)
        {
            Ok(()) => decided = true,
            Err(error) if !decided => {
                abort(
                    participants,
                    transaction,
                    &names_in_decision,
                    &error.to_string(),
                );
                return Err(error);
            }
            Err(error) => {
                pending.get_or_insert(error.to_string());
            }
        }
    }

    // Phase three: apply each intent with its decision, atomically.
    for participant in &prepared {
        if let Err(error) = participant
            .database
            .commit_distributed(transaction, &names_in_decision)
        {
            pending.get_or_insert(error.to_string());
        }
    }
    match pending {
        None => {
            for participant in &prepared {
                let _ = participant.database.forget_decision(transaction);
            }
            Ok(())
        }
        Some(error) => Err(SpydError::Internal(format!(
            "the transaction committed, but a participant could not apply it yet ({error}); its \
             intent stays locked and is applied when that database next opens"
        ))),
    }
}

/// Abort `transaction` on every participant. Each abort is one batch that
/// records the decision and drops the intent, and a participant that never
/// prepared still records it, so a late prepare is refused.
fn abort(participants: &[Participant], transaction: u64, names: &[String], reason: &str) {
    for participant in participants {
        let _ = participant
            .database
            .abort_distributed(transaction, names, reason);
    }
}

/// One participant reached over the wire, on another server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteParticipant {
    /// The name the decision uses.
    pub name: String,
    /// Its SpydWire address, such as `127.0.0.1:5433`.
    pub address: String,
    /// The token that authenticates this coordinator to it.
    pub token: String,
}

impl RemoteParticipant {
    /// A participant called `name` at `address`, authenticated by `token`.
    pub fn new(
        name: impl Into<String>,
        address: impl Into<String>,
        token: impl Into<String>,
    ) -> RemoteParticipant {
        RemoteParticipant {
            name: name.into(),
            address: address.into(),
            token: token.into(),
        }
    }
}

/// Commit across participants on **other servers**, over the wire.
///
/// The protocol is the in-process one carried over SpydWire. The decision is
/// made at one place: the participant of the first intent is the decision
/// holder. Before its commit decision is durable, any failure aborts every
/// participant. Once it is durable the transaction is committed: later
/// failures never abort anything, they leave the transaction pending, and
/// [`resolve_remote`] finishes it from the holder's decision. A participant
/// that restarts while undecided keeps its intent locked until then.
pub fn commit_remote(
    participants: &[RemoteParticipant],
    transaction: u64,
    intents: Vec<PreparedIntent>,
) -> SpydResult<()> {
    use crate::wire_client::WireClient;

    for intent in &intents {
        if !participants
            .iter()
            .any(|one| one.name == intent.participant)
        {
            return Err(SpydError::InvalidArgument(format!(
                "the intent of `{}` has no participant; the participants are {}",
                intent.participant,
                participants
                    .iter()
                    .map(|one| format!("`{}`", one.name))
                    .collect::<Vec<_>>()
                    .join(", ")
            )));
        }
    }
    let Some(first) = intents.first() else {
        return Ok(());
    };
    let find = |name: &str| {
        participants
            .iter()
            .find(|one| one.name == name)
            .expect("the participants were checked above")
    };
    let holder = find(&first.participant);
    let names_in_decision: Vec<String> = intents
        .iter()
        .map(|intent| intent.participant.clone())
        .collect();
    let abort_all = |reason: &str| {
        for intent in &intents {
            let _ = WireClient::decide_abort(find(&intent.participant), transaction, reason);
        }
    };

    // Phase one: durable and locked on every participant, or nothing happens.
    for intent in &intents {
        let mut remote = intent.clone();
        remote.origin = IntentOrigin::Remote;
        if let Err(error) =
            WireClient::prepare(find(&intent.participant), transaction, &remote.encode())
        {
            abort_all(&error.to_string());
            return Err(error);
        }
    }

    // Phase two: the decision, first at the holder.
    let record = DecisionRecord {
        transaction,
        participants: names_in_decision,
        decision: Decision::Commit,
    };
    let encoded = record.encode();
    if let Err(error) = WireClient::decide(holder, transaction, &encoded) {
        // The reply may have been lost after the holder wrote the decision.
        // Ask; if the holder cannot say, the outcome is unknown and nothing
        // may be aborted.
        match WireClient::query_decision(holder, transaction) {
            Ok(Some(Decision::Commit)) => {}
            Ok(Some(Decision::Abort { .. })) => {
                abort_all("the decision holder aborted");
                return Err(error);
            }
            Ok(None) => {
                // The holder has no decision, so an abort written there now
                // is final, and only then is it safe to abort the others.
                if WireClient::decide_abort(holder, transaction, &error.to_string()).is_ok() {
                    abort_all(&error.to_string());
                    return Err(error);
                }
                return Err(in_doubt(transaction, &holder.name, &error.to_string()));
            }
            Err(query) => {
                return Err(in_doubt(transaction, &holder.name, &query.to_string()));
            }
        }
    }

    // Committed. Tell everyone else, then apply everywhere.
    let mut pending = None;
    for intent in &intents[1..] {
        if let Err(error) = WireClient::decide(find(&intent.participant), transaction, &encoded) {
            pending.get_or_insert(error.to_string());
        }
    }
    for intent in &intents {
        if let Err(error) = WireClient::apply_prepared(find(&intent.participant), transaction) {
            pending.get_or_insert(error.to_string());
        }
    }
    match pending {
        None => Ok(()),
        Some(error) => Err(SpydError::Replication {
            message: format!(
                "the transaction {transaction} committed, but a participant has not applied it \
                 yet ({error}); `resolve_remote` finishes it"
            ),
            outcome_unknown: false,
        }),
    }
}

/// Finish a remote transaction from its decision holder's decision.
///
/// `holder` is the participant that holds the decision (the first intent's
/// participant). With a commit decision every participant is told to commit;
/// with an abort, or with no decision once the holder accepts an abort, every
/// participant is told to abort. If the holder cannot be reached the outcome
/// stays unknown and nothing changes.
pub fn resolve_remote(
    holder: &RemoteParticipant,
    others: &[RemoteParticipant],
    transaction: u64,
    names: &[String],
) -> SpydResult<Decision> {
    use crate::wire_client::WireClient;

    let decision = match WireClient::query_decision(holder, transaction)? {
        Some(decision) => decision,
        None => {
            let reason = "resolved without a commit decision".to_owned();
            WireClient::decide_abort(holder, transaction, &reason)?;
            Decision::Abort { reason }
        }
    };
    let record = DecisionRecord {
        transaction,
        participants: names.to_vec(),
        decision: decision.clone(),
    };
    let encoded = record.encode();
    for participant in std::iter::once(holder).chain(others.iter()) {
        WireClient::decide(participant, transaction, &encoded)?;
        if decision == Decision::Commit {
            WireClient::apply_prepared(participant, transaction)?;
        }
    }
    Ok(decision)
}

fn in_doubt(transaction: u64, holder: &str, reason: &str) -> SpydError {
    SpydError::Replication {
        message: format!(
            "the outcome of transaction {transaction} is unknown: the decision holder `{holder}` \
             did not answer ({reason}); `resolve_remote` settles it once it does"
        ),
        outcome_unknown: true,
    }
}

/// Finish or re-lock every prepared transaction in `database`.
///
/// Called when a database opens, before it serves. An intent with a commit
/// decision is applied, atomically with the removal of the intent; one with
/// an abort decision is dropped. An undecided intent depends on where its
/// coordinator ran: a coordinator in this process stopped with it before
/// deciding, so the intent is aborted; a remote coordinator may already have
/// committed, so the intent stays prepared and its footprint is locked again
/// until that coordinator sends the decision. An intent that cannot be
/// applied is reported and stays locked, so it is never lost and never
/// overwritten.
pub fn recover(database: &Database) -> SpydResult<Recovered> {
    let mut recovered = Recovered::default();
    for (transaction, bytes) in database.prepared_intents()? {
        let decision = database.decision_record(transaction)?;
        if !PreparedIntent::is_binary(&bytes) {
            // The retired JSON layout cannot be applied by the engine.
            match decision.map(|record| record.decision) {
                Some(Decision::Commit) => recovered.failed.push((
                    transaction,
                    String::new(),
                    "a committed intent uses a retired format and needs an operator".to_owned(),
                )),
                _ => {
                    database.discard_legacy_intent(transaction)?;
                    recovered.aborted += 1;
                }
            }
            continue;
        }
        let intent = PreparedIntent::decode(&bytes)?;
        match decision.map(|record| record.decision) {
            Some(Decision::Commit) => {
                database.restore_prepared_footprint(transaction, &intent);
                match database.commit_distributed(transaction, &[]) {
                    Ok(_) => recovered.committed += 1,
                    Err(error) => recovered.failed.push((
                        transaction,
                        intent.participant.clone(),
                        error.to_string(),
                    )),
                }
            }
            Some(Decision::Abort { reason }) => {
                database.abort_distributed(transaction, &[], &reason)?;
                recovered.aborted += 1;
            }
            None => match intent.origin {
                IntentOrigin::Local => {
                    database.abort_distributed(
                        transaction,
                        &[],
                        "the coordinator stopped before it decided",
                    )?;
                    recovered.aborted += 1;
                }
                IntentOrigin::Remote => {
                    database.restore_prepared_footprint(transaction, &intent);
                    recovered.in_doubt += 1;
                }
            },
        }
    }
    Ok(recovered)
}

/// What a recovery pass did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Recovered {
    /// Transactions applied because their decision was commit.
    pub committed: usize,
    /// Transactions dropped because they were aborted or never decided by a
    /// coordinator in this process.
    pub aborted: usize,
    /// Transactions prepared for a remote coordinator and still undecided;
    /// their footprints are locked again.
    pub in_doubt: usize,
    /// Transactions that could not be applied, with the reason.
    pub failed: Vec<(u64, String, String)>,
}

/// The key of a prepared intent.
pub fn intent_key(transaction: u64) -> Vec<u8> {
    let mut key = vec![PREPARED_NAMESPACE, 0];
    key.extend_from_slice(&transaction.to_be_bytes());
    key
}

/// The key of a decision record.
pub fn decision_key(transaction: u64) -> Vec<u8> {
    let mut key = vec![PREPARED_NAMESPACE, 1];
    key.extend_from_slice(&transaction.to_be_bytes());
    key
}

/// The prefix of every prepared intent.
pub fn intent_prefix() -> Vec<u8> {
    vec![PREPARED_NAMESPACE, 0]
}

/// The prefix of every decision record.
pub fn decision_prefix() -> Vec<u8> {
    vec![PREPARED_NAMESPACE, 1]
}

fn names(participants: &[Participant]) -> String {
    participants
        .iter()
        .map(|one| format!("`{}`", one.name))
        .collect::<Vec<_>>()
        .join(", ")
}

fn read_bytes(bytes: &mut &[u8], count: usize) -> SpydResult<Vec<u8>> {
    if bytes.len() < count {
        return Err(corrupt("a two-phase record is truncated"));
    }
    let (taken, rest) = bytes.split_at(count);
    *bytes = rest;
    Ok(taken.to_vec())
}

fn read_number(bytes: &mut &[u8], width: usize) -> SpydResult<u64> {
    let taken = read_bytes(bytes, width)?;
    Ok(match width {
        4 => u64::from(u32::from_be_bytes(taken.try_into().expect("four bytes"))),
        8 => u64::from_be_bytes(taken.try_into().expect("eight bytes")),
        _ => return Err(corrupt("a two-phase record has a bad field width")),
    })
}

fn read_text(bytes: &mut &[u8], width: usize) -> SpydResult<String> {
    let count = read_number(bytes, width)? as usize;
    String::from_utf8(read_bytes(bytes, count)?)
        .map_err(|_| corrupt("a two-phase record holds invalid UTF-8"))
}

fn corrupt(message: impl Into<String>) -> SpydError {
    SpydError::Corruption(message.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use spyd_core::config::SpydConfig;
    use spyd_core::types::datum::Value;
    use tempfile::TempDir;

    fn open(directory: &std::path::Path) -> Arc<Database> {
        let mut config = SpydConfig::default();
        config.storage.data_dir = directory.to_path_buf();
        Arc::new(Database::open(&config).unwrap())
    }

    fn pair() -> (TempDir, TempDir, Participant, Participant) {
        let left = TempDir::new().unwrap();
        let right = TempDir::new().unwrap();
        let left_database = open(left.path());
        let right_database = open(right.path());
        left_database
            .execute("create collection a { id: u64 primary, v: i64 }")
            .unwrap();
        right_database
            .execute("create collection b { id: u64 primary, v: i64 }")
            .unwrap();
        (
            left,
            right,
            Participant::new("left", left_database),
            Participant::new("right", right_database),
        )
    }

    fn count(database: &Database, source: &str) -> u64 {
        match &database.execute(source).unwrap().rows[0][0] {
            Value::U64(count) => *count,
            value => panic!("not a count: {value:?}"),
        }
    }

    /// Prepare a transaction that inserts one row, and answer its intent.
    fn prepared(database: &Database, name: &str, source: &str) -> PreparedIntent {
        let mut transaction = database.begin();
        transaction
            .execute_with(&crate::security::Session::system(), source, &[])
            .unwrap();
        transaction.into_prepared(name).unwrap()
    }

    #[test]
    fn a_transaction_across_two_databases_commits_in_both() {
        let (_left, _right, left, right) = pair();
        let intents = vec![
            prepared(&left.database, "left", "a | insert { id: 1, v: 10 }"),
            prepared(&right.database, "right", "b | insert { id: 2, v: 20 }"),
        ];
        // Nothing is visible while only the intents exist.
        assert_eq!(count(&left.database, "a | count"), 0);
        assert_eq!(count(&right.database, "b | count"), 0);
        commit(&[left.clone(), right.clone()], 1, intents).unwrap();
        assert_eq!(
            left.database.execute("a | pick v").unwrap().rows,
            vec![vec![Value::I64(10)]]
        );
        assert_eq!(
            right.database.execute("b | pick v").unwrap().rows,
            vec![vec![Value::I64(20)]]
        );
        // The intents and the decisions are gone, so a second recovery is a
        // no-op rather than a second write.
        assert!(left.database.prepared_intents().unwrap().is_empty());
        assert!(recover(&left.database).unwrap() == Recovered::default());
    }

    #[test]
    fn an_intent_with_no_decision_is_dropped_by_recovery() {
        let (_left, _right, left, _right_participant) = pair();
        let intent = prepared(&left.database, "left", "a | insert { id: 5, v: 50 }");
        left.database.prepare_distributed(9, &intent).unwrap();
        assert_eq!(count(&left.database, "a | count"), 0);
        let recovered = recover(&left.database).unwrap();
        assert_eq!(recovered.aborted, 1);
        assert_eq!(recovered.committed, 0);
        assert_eq!(
            count(&left.database, "a | count"),
            0,
            "a transaction with no decision is not applied"
        );
        assert!(left.database.prepared_intents().unwrap().is_empty());
    }

    #[test]
    fn recovery_applies_an_intent_whose_decision_is_commit() {
        let (_left, _right, left, _right_participant) = pair();
        let intent = prepared(&left.database, "left", "a | insert { id: 6, v: 60 }");
        left.database.prepare_distributed(10, &intent).unwrap();
        let record = DecisionRecord {
            transaction: 10,
            participants: vec!["left".to_owned()],
            decision: Decision::Commit,
        };
        left.database.decide_distributed(10, &record).unwrap();
        // The apply is skipped, which is what a stop between the decision and
        // the write leaves behind.
        assert_eq!(count(&left.database, "a | count"), 0);
        let recovered = recover(&left.database).unwrap();
        assert_eq!(recovered.committed, 1);
        assert!(recovered.failed.is_empty());
        assert_eq!(count(&left.database, "a | count"), 1);
    }

    #[test]
    fn an_intent_whose_participant_is_not_named_is_refused() {
        let (_left, _right, left, _right_participant) = pair();
        let intent = prepared(&left.database, "elsewhere", "a | insert { id: 7, v: 70 }");
        let error = commit(std::slice::from_ref(&left), 11, vec![intent]).unwrap_err();
        assert!(error.to_string().contains("elsewhere"), "{error}");
        assert_eq!(count(&left.database, "a | count"), 0);
    }

    #[test]
    fn an_intent_and_a_decision_round_trip() {
        let intent = PreparedIntent {
            participant: "left".to_owned(),
            operations: vec![
                BatchOperation::Put {
                    key: vec![2, 1, 2],
                    value: vec![9, 9],
                },
                BatchOperation::Delete { key: vec![2, 3] },
            ],
            reads: vec![vec![2, 7], vec![2, 8, 8]],
            snapshot: 42,
            catalog_changed: false,
            base_catalog_generation: 0,
            catalog_snapshot: None,
            ranges: vec![(vec![2, 1], Some(vec![2, 2])), (vec![2, 9], None)],
            origin: IntentOrigin::Remote,
        };
        assert_eq!(PreparedIntent::decode(&intent.encode()).unwrap(), intent);
        let ddl_intent = PreparedIntent {
            participant: "left".to_owned(),
            operations: vec![BatchOperation::Put {
                key: vec![2, 1],
                value: vec![1, 2, 3],
            }],
            reads: vec![],
            snapshot: 99,
            catalog_changed: true,
            base_catalog_generation: 7,
            catalog_snapshot: Some(vec![10, 20, 30, 40]),
            ranges: Vec::new(),
            origin: IntentOrigin::Local,
        };
        assert_eq!(
            PreparedIntent::decode(&ddl_intent.encode()).unwrap(),
            ddl_intent
        );
        let record = DecisionRecord {
            transaction: 7,
            participants: vec!["left".to_owned(), "right".to_owned()],
            decision: Decision::Abort {
                reason: "a participant refused".to_owned(),
            },
        };
        assert_eq!(DecisionRecord::decode(&record.encode()).unwrap(), record);
        for truncated in [vec![], vec![0u8; 3], vec![0u8; 9]] {
            assert!(PreparedIntent::decode(&truncated).is_err());
            assert!(DecisionRecord::decode(&truncated).is_err());
        }
    }

    fn commit_record(transaction: u64) -> DecisionRecord {
        DecisionRecord {
            transaction,
            participants: vec!["left".to_owned()],
            decision: Decision::Commit,
        }
    }

    #[test]
    fn a_prepared_footprint_blocks_other_writers_until_it_is_decided() {
        let (_left, _right, left, _right_participant) = pair();
        let intent = prepared(&left.database, "left", "a | insert { id: 1, v: 10 }");
        left.database.prepare_distributed(20, &intent).unwrap();
        // A writer of the same key cannot commit while the prepared
        // transaction holds it, so the promised commit cannot be broken.
        let error = left
            .database
            .execute("a | insert { id: 1, v: 99 }")
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("prepared distributed transaction 20"),
            "{error}"
        );
        // An unrelated key is free.
        left.database
            .execute("a | insert { id: 2, v: 20 }")
            .unwrap();
        left.database
            .decide_distributed(20, &commit_record(20))
            .unwrap();
        assert_eq!(
            left.database.commit_distributed(20, &[]).unwrap(),
            crate::database::CommitOutcome::Committed
        );
        assert_eq!(count(&left.database, "a | count"), 2);
        assert_eq!(left.database.prepared_transaction_count(), 0);
        // The lock is gone with the commit.
        left.database
            .execute("a | where id == 1 | set { v: 11 }")
            .unwrap();
        // A second commit is a no-op, never a second write.
        assert_eq!(
            left.database.commit_distributed(20, &[]).unwrap(),
            crate::database::CommitOutcome::AlreadyCommitted
        );
    }

    #[test]
    fn prepare_validates_the_snapshot_so_commit_cannot_conflict_later() {
        let (_left, _right, left, _right_participant) = pair();
        left.database
            .execute("a | insert { id: 3, v: 30 }")
            .unwrap();
        let mut transaction = left.database.begin();
        transaction
            .execute_with(
                &crate::security::Session::system(),
                "a | where id == 3 | set { v: 31 }",
                &[],
            )
            .unwrap();
        let intent = transaction.into_prepared("left").unwrap();
        // Someone else commits the same row after the snapshot.
        left.database
            .execute("a | where id == 3 | set { v: 32 }")
            .unwrap();
        let error = left.database.prepare_distributed(21, &intent).unwrap_err();
        assert!(
            matches!(
                error,
                SpydError::Query(spyd_core::error::QueryError::SerializationConflict(_))
            ),
            "{error}"
        );
        assert!(left.database.prepared_intent(21).unwrap().is_none());
        assert_eq!(left.database.prepared_transaction_count(), 0);
    }

    #[test]
    fn two_prepared_transactions_cannot_hold_the_same_key() {
        let (_left, _right, left, _right_participant) = pair();
        let first = prepared(&left.database, "left", "a | insert { id: 4, v: 40 }");
        let second = prepared(&left.database, "left", "a | insert { id: 4, v: 41 }");
        left.database.prepare_distributed(22, &first).unwrap();
        assert!(left.database.prepare_distributed(23, &second).is_err());
        left.database.abort_distributed(22, &[], "test").unwrap();
        // With the first released, the second may prepare.
        left.database.prepare_distributed(23, &second).unwrap();
    }

    #[test]
    fn a_decision_is_final() {
        let (_left, _right, left, _right_participant) = pair();
        let intent = prepared(&left.database, "left", "a | insert { id: 5, v: 50 }");
        left.database.prepare_distributed(24, &intent).unwrap();
        left.database
            .decide_distributed(24, &commit_record(24))
            .unwrap();
        // The same decision again is accepted; the opposite one never is.
        left.database
            .decide_distributed(24, &commit_record(24))
            .unwrap();
        assert!(left.database.abort_distributed(24, &[], "late").is_err());
        left.database.commit_distributed(24, &[]).unwrap();
        assert!(left.database.abort_distributed(24, &[], "late").is_err());

        // An abort is final too, and a prepare that arrives after it is
        // refused rather than resurrecting the transaction.
        let other = prepared(&left.database, "left", "a | insert { id: 6, v: 60 }");
        left.database
            .abort_distributed(25, &[], "coordinator gave up")
            .unwrap();
        assert!(left.database.prepare_distributed(25, &other).is_err());
        assert!(left.database.commit_distributed(25, &[]).is_err());
        assert_eq!(count(&left.database, "a | where id == 6 | count"), 0);
    }

    #[test]
    fn an_undecided_intent_of_a_remote_coordinator_survives_a_restart_locked() {
        let directory = TempDir::new().unwrap();
        {
            let database = open(directory.path());
            database
                .execute("create collection a { id: u64 primary, v: i64 }")
                .unwrap();
            let mut intent = prepared(&database, "left", "a | insert { id: 7, v: 70 }");
            intent.origin = IntentOrigin::Remote;
            database.prepare_distributed(26, &intent).unwrap();
        }
        // The participant restarts with no decision. Its coordinator may have
        // committed, so the intent must stay and stay locked.
        let database = open(directory.path());
        assert!(database.prepared_intent(26).unwrap().is_some());
        assert_eq!(database.prepared_transaction_count(), 1);
        let error = database.execute("a | insert { id: 7, v: 71 }").unwrap_err();
        assert!(
            error
                .to_string()
                .contains("prepared distributed transaction 26"),
            "{error}"
        );
        // The coordinator's commit arrives and is applied exactly once.
        database.decide_distributed(26, &commit_record(26)).unwrap();
        database.commit_distributed(26, &[]).unwrap();
        assert_eq!(
            database.execute("a | where id == 7 | pick v").unwrap().rows,
            vec![vec![Value::I64(70)]]
        );
    }

    #[test]
    fn an_undecided_intent_of_a_local_coordinator_is_aborted_on_restart() {
        let directory = TempDir::new().unwrap();
        {
            let database = open(directory.path());
            database
                .execute("create collection a { id: u64 primary, v: i64 }")
                .unwrap();
            let intent = prepared(&database, "left", "a | insert { id: 8, v: 80 }");
            database.prepare_distributed(27, &intent).unwrap();
        }
        let database = open(directory.path());
        assert!(database.prepared_intent(27).unwrap().is_none());
        assert_eq!(database.prepared_transaction_count(), 0);
        assert!(matches!(
            database
                .decision_record(27)
                .unwrap()
                .map(|record| record.decision),
            Some(Decision::Abort { .. })
        ));
        database.execute("a | insert { id: 8, v: 81 }").unwrap();
    }

    #[test]
    fn a_commit_decision_found_on_restart_is_applied_atomically() {
        let directory = TempDir::new().unwrap();
        {
            let database = open(directory.path());
            database
                .execute("create collection a { id: u64 primary, v: i64 }")
                .unwrap();
            let mut intent = prepared(&database, "left", "a | insert { id: 9, v: 90 }");
            intent.origin = IntentOrigin::Remote;
            database.prepare_distributed(28, &intent).unwrap();
            database.decide_distributed(28, &commit_record(28)).unwrap();
            // Stop between the decision and the apply.
        }
        let database = open(directory.path());
        assert_eq!(count(&database, "a | where id == 9 | count"), 1);
        assert!(database.prepared_intent(28).unwrap().is_none());
        assert_eq!(database.prepared_transaction_count(), 0);
        // Reopening again neither applies twice nor fails.
        drop(database);
        let database = open(directory.path());
        assert_eq!(count(&database, "a | where id == 9 | count"), 1);
    }

    #[test]
    fn a_prepare_racing_an_abort_never_locks_keys_under_the_abort() {
        let (_left, _right, left, _right_participant) = pair();
        let database = Arc::clone(&left.database);
        for round in 0..64u64 {
            let transaction = 1_000 + round;
            let intent = prepared(
                &database,
                "left",
                &format!("a | insert {{ id: {}, v: 1 }}", 10_000 + round),
            );
            let preparer = {
                let database = Arc::clone(&database);
                std::thread::spawn(move || {
                    let _ = database.prepare_distributed(transaction, &intent);
                })
            };
            let aborter = {
                let database = Arc::clone(&database);
                std::thread::spawn(move || {
                    let _ = database.abort_distributed(transaction, &[], "race");
                })
            };
            preparer.join().unwrap();
            aborter.join().unwrap();
            // Whichever ran first, the abort is the final word and no intent or
            // lock outlives it.
            assert!(matches!(
                database
                    .decision_record(transaction)
                    .unwrap()
                    .map(|r| r.decision),
                Some(Decision::Abort { .. })
            ));
            assert!(
                database.prepared_intent(transaction).unwrap().is_none(),
                "round {round}"
            );
        }
        assert_eq!(database.prepared_transaction_count(), 0);
    }

    #[test]
    fn the_intent_and_decision_keys_do_not_collide() {
        assert_eq!(intent_key(1)[..2], [PREPARED_NAMESPACE, 0]);
        assert_eq!(decision_key(1)[..2], [PREPARED_NAMESPACE, 1]);
        assert_ne!(intent_key(1), decision_key(1));
        assert_eq!(intent_prefix(), intent_key(0)[..2].to_vec());
        assert_eq!(decision_prefix(), decision_key(0)[..2].to_vec());
    }
}
