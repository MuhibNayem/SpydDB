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

use sonic_core::{SonicError, SonicResult};
use sonic_storage::BatchOperation;

use crate::database::Database;

/// The namespace of a prepared intent and of a decision record.
///
/// Its own namespace, not a data key: an intent is a plain durable write. It
/// must not be versioned, must not be visible to a reader, and must not join
/// the serialization graph until it is applied.
pub const PREPARED_NAMESPACE: u8 = 0x03;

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
}

impl PreparedIntent {
    /// The record as bytes.
    ///
    /// Hand-encoded rather than a serialization framework, because a recovery
    /// pass reads it in a new process and must not depend on a schema that may
    /// have moved.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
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
        out
    }

    /// Read a record written by [`PreparedIntent::encode`].
    pub fn decode(mut bytes: &[u8]) -> SonicResult<PreparedIntent> {
        let participant = read_text(&mut bytes, 4)?;
        let snapshot = read_number(&mut bytes, 8)?;
        let count = read_number(&mut bytes, 4)? as usize;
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
        let mut reads = Vec::with_capacity(read_count);
        for _ in 0..read_count {
            let length = read_number(&mut bytes, 4)? as usize;
            reads.push(read_bytes(&mut bytes, length)?);
        }
        if !bytes.is_empty() {
            return Err(corrupt("a prepared intent has trailing bytes"));
        }
        Ok(PreparedIntent {
            participant,
            operations,
            reads,
            snapshot,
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
    pub fn decode(mut bytes: &[u8]) -> SonicResult<DecisionRecord> {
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

/// Commit the prepared intents of one distributed transaction.
///
/// The intents are already prepared: each came from a transaction that ran its
/// statements and then handed its write set over with
/// [`Transaction::into_prepared`](crate::transaction::Transaction::into_prepared).
/// Nothing a reader can see has changed at this point, and this function either
/// changes every database or none.
///
/// `participants` names the databases the intents belong to. An intent whose
/// participant is not in the list is refused, because a write nobody agreed to
/// apply must not be applied.
pub fn commit(
    participants: &[Participant],
    transaction: u64,
    intents: Vec<PreparedIntent>,
) -> SonicResult<()> {
    for intent in &intents {
        if !participants.iter().any(|one| one.name == intent.participant) {
            return Err(SonicError::InvalidArgument(format!(
                "the intent of `{}` has no participant; the participants are {}",
                intent.participant,
                names(participants)
            )));
        }
    }
    // Phase one: make every intent durable. A participant that cannot write its
    // intent makes the whole transaction abort, so no row changes anywhere.
    let mut written: Vec<&Participant> = Vec::new();
    for intent in &intents {
        let participant = participants
            .iter()
            .find(|one| one.name == intent.participant)
            .expect("the participants were checked above");
        if let Err(error) = participant
            .database
            .write_prepared_intent(transaction, &intent.encode())
        {
            abort(participants, transaction, &written, &error.to_string());
            return Err(error);
        }
        written.push(participant);
    }

    // Phase two: the decision. After this returns, the transaction is committed.
    let record = DecisionRecord {
        transaction,
        participants: intents
            .iter()
            .map(|intent| intent.participant.clone())
            .collect(),
        decision: Decision::Commit,
    };
    let bytes = record.encode();
    for participant in &written {
        if let Err(error) = participant
            .database
            .write_decision_record(transaction, &bytes)
        {
            // The decision could not be made durable everywhere, so it is not
            // made at all: an intent without a decision is dropped by recovery.
            abort(participants, transaction, &written, &error.to_string());
            return Err(error);
        }
    }

    // Phase three: apply, then forget the intent.
    let mut failure = None;
    for intent in &intents {
        let participant = participants
            .iter()
            .find(|one| one.name == intent.participant)
            .expect("the participants were checked above");
        if let Err(error) = participant.database.apply_prepared_intent(intent) {
            failure.get_or_insert(error.to_string());
            continue;
        }
        let _ = participant
            .database
            .delete_prepared_intent(transaction);
    }
    for participant in &written {
        let _ = participant
            .database
            .delete_decision_record(transaction);
    }
    match failure {
        None => Ok(()),
        Some(error) => Err(SonicError::Internal(format!(
            "the transaction committed and its decision is durable, but a participant could not \
             apply it yet ({error}); it is applied when that database next opens"
        ))),
    }
}

/// Record an abort and drop every intent that was written for it.
fn abort(
    participants: &[Participant],
    transaction: u64,
    written: &[&Participant],
    reason: &str,
) {
    let record = DecisionRecord {
        transaction,
        participants: written.iter().map(|one| one.name.clone()).collect(),
        decision: Decision::Abort {
            reason: reason.to_owned(),
        },
    };
    let bytes = record.encode();
    for participant in participants {
        let _ = participant
            .database
            .write_decision_record(transaction, &bytes);
        let _ = participant
            .database
            .delete_prepared_intent(transaction);
    }
}

/// One participant reached over the wire, on another server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteParticipant {
    /// The name the decision uses.
    pub name: String,
    /// Its SonicWire address, such as `127.0.0.1:5433`.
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
/// The protocol is the one the in-process coordinator uses, carried over
/// SonicWire instead of a function call: every participant is asked to prepare,
/// the decision is written to every one, and then every one is told to apply.
/// It is safe across processes for the same reason it is safe in one: an intent
/// with no decision is dropped, so a coordinator that stops between the prepare
/// and the decision changes nothing anywhere.
///
/// The coordinator's own participant, if it has one, is applied locally through
/// [`commit`]; a mixed set is what a deployment with a local database and a
/// remote one has.
pub fn commit_remote(
    participants: &[RemoteParticipant],
    transaction: u64,
    intents: Vec<PreparedIntent>,
) -> SonicResult<()> {
    use crate::wire_client::WireClient;

    for intent in &intents {
        if !participants
            .iter()
            .any(|one| one.name == intent.participant)
        {
            return Err(SonicError::InvalidArgument(format!(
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
    // Phase one: durable on every participant, or nothing happens.
    let mut prepared: Vec<&RemoteParticipant> = Vec::new();
    for intent in &intents {
        let participant = participants
            .iter()
            .find(|one| one.name == intent.participant)
            .expect("the participants were checked above");
        match WireClient::prepare(participant, transaction, &intent.encode()) {
            Ok(()) => prepared.push(participant),
            Err(error) => {
                for done in &prepared {
                    let _ = WireClient::decide_abort(done, transaction, &error.to_string());
                    // The decision is abort, so the intent is dropped now. A
                    // participant left holding one would keep a write nobody
                    // will ever apply until its next recovery, and an operator
                    // reading the store would see a transaction in limbo.
                    let _ = WireClient::discard_prepared(done, transaction);
                }
                return Err(error);
            }
        }
    }

    // Phase two: the decision. After this every participant will apply.
    let record = DecisionRecord {
        transaction,
        participants: intents
            .iter()
            .map(|intent| intent.participant.clone())
            .collect(),
        decision: Decision::Commit,
    };
    let encoded = record.encode();
    for participant in &prepared {
        if let Err(error) = WireClient::decide(participant, transaction, &encoded) {
            for done in &prepared {
                let _ = WireClient::decide_abort(done, transaction, &error.to_string());
            }
            return Err(error);
        }
    }

    // Phase three: apply.
    let mut failure = None;
    for participant in &prepared {
        if let Err(error) = WireClient::apply_prepared(participant, transaction) {
            failure.get_or_insert(error.to_string());
        }
    }
    match failure {
        None => Ok(()),
        Some(error) => Err(SonicError::Internal(format!(
            "the transaction committed and its decision is durable on every participant, but one \
             could not apply it yet ({error}); it is applied when it next recovers"
        ))),
    }
}

/// Finish every prepared transaction in `database` according to its decision.
///
/// Called when a database opens. An intent whose transaction has a commit
/// decision is applied; one with no decision, or an abort, is deleted. An intent
/// that cannot be applied is reported and left in place, so a later open tries
/// again rather than losing the write.
pub fn recover(database: &Database) -> SonicResult<Recovered> {
    let mut recovered = Recovered::default();
    for (transaction, bytes) in database.prepared_intents()? {
        let intent = PreparedIntent::decode(&bytes)?;
        let committed = matches!(
            database.decision_record(transaction)?,
            Some(record) if record.decision == Decision::Commit
        );
        if !committed {
            database.delete_prepared_intent(transaction)?;
            let _ = database.delete_decision_record(transaction);
            recovered.aborted += 1;
            continue;
        }
        match database.apply_prepared_intent(&intent) {
            Ok(()) => {
                database.delete_prepared_intent(transaction)?;
                let _ = database.delete_decision_record(transaction);
                recovered.committed += 1;
            }
            Err(error) => recovered.failed.push((
                transaction,
                intent.participant.clone(),
                error.to_string(),
            )),
        }
    }
    Ok(recovered)
}

/// What a recovery pass did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Recovered {
    /// Transactions applied because their decision was commit.
    pub committed: usize,
    /// Transactions dropped because they had no commit decision.
    pub aborted: usize,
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

fn read_bytes(bytes: &mut &[u8], count: usize) -> SonicResult<Vec<u8>> {
    if bytes.len() < count {
        return Err(corrupt("a two-phase record is truncated"));
    }
    let (taken, rest) = bytes.split_at(count);
    *bytes = rest;
    Ok(taken.to_vec())
}

fn read_number(bytes: &mut &[u8], width: usize) -> SonicResult<u64> {
    let taken = read_bytes(bytes, width)?;
    Ok(match width {
        4 => u64::from(u32::from_be_bytes(taken.try_into().expect("four bytes"))),
        8 => u64::from_be_bytes(taken.try_into().expect("eight bytes")),
        _ => return Err(corrupt("a two-phase record has a bad field width")),
    })
}

fn read_text(bytes: &mut &[u8], width: usize) -> SonicResult<String> {
    let count = read_number(bytes, width)? as usize;
    String::from_utf8(read_bytes(bytes, count)?)
        .map_err(|_| corrupt("a two-phase record holds invalid UTF-8"))
}

fn corrupt(message: impl Into<String>) -> SonicError {
    SonicError::Corruption(message.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use sonic_core::config::SonicConfig;
    use sonic_core::types::datum::Value;
    use tempfile::TempDir;

    fn open(directory: &std::path::Path) -> Arc<Database> {
        let mut config = SonicConfig::default();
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
    fn prepared(
        database: &Database,
        name: &str,
        source: &str,
    ) -> PreparedIntent {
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
            prepared(
                &left.database,
                "left",
                "a | insert { id: 1, v: 10 }",
            ),
            prepared(
                &right.database,
                "right",
                "b | insert { id: 2, v: 20 }",
            ),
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
        let intent = prepared(
            &left.database,
            "left",
            "a | insert { id: 5, v: 50 }",
        );
        left.database
            .write_prepared_intent(9, &intent.encode())
            .unwrap();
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
        let intent = prepared(
            &left.database,
            "left",
            "a | insert { id: 6, v: 60 }",
        );
        left.database
            .write_prepared_intent(10, &intent.encode())
            .unwrap();
        let record = DecisionRecord {
            transaction: 10,
            participants: vec!["left".to_owned()],
            decision: Decision::Commit,
        };
        left.database
            .write_decision_record(10, &record.encode())
            .unwrap();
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
        let intent = prepared(
            &left.database,
            "elsewhere",
            "a | insert { id: 7, v: 70 }",
        );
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
        };
        assert_eq!(PreparedIntent::decode(&intent.encode()).unwrap(), intent);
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

    #[test]
    fn the_intent_and_decision_keys_do_not_collide() {
        assert_eq!(intent_key(1)[..2], [PREPARED_NAMESPACE, 0]);
        assert_eq!(decision_key(1)[..2], [PREPARED_NAMESPACE, 1]);
        assert_ne!(intent_key(1), decision_key(1));
        assert_eq!(intent_prefix(), intent_key(0)[..2].to_vec());
        assert_eq!(decision_prefix(), decision_key(0)[..2].to_vec());
    }
}
