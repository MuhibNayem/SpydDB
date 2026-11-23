//! A minimal SonicWire client, for the coordinator to reach its participants.
//!
//! It is deliberately small: it opens a connection, authenticates, sends one
//! two-phase message, and reads one answer. It is not the driver in `clients/`;
//! it exists so the engine can reach another server's participant without the
//! server crate depending on a driver-facing API.

use std::net::TcpStream;
use std::time::Duration;

use base64::Engine as _;
use sonic_core::{SonicError, SonicResult};
use sonic_wire::{Request, Response, decode_response, encode_request, read_frame, write_frame};

use crate::distributed::{DecisionRecord, RemoteParticipant};

/// The timeout of one two-phase call. A participant that does not answer is
/// treated as having failed to prepare, which aborts the transaction rather
/// than leaving it half-decided.
const TIMEOUT: Duration = Duration::from_secs(30);

/// A connection to one participant.
pub(crate) struct WireClient;

impl WireClient {
    /// Ask a participant to hold an intent durably.
    pub(crate) fn prepare(
        participant: &RemoteParticipant,
        transaction: u64,
        intent: &[u8],
    ) -> SonicResult<()> {
        let response = exchange(
            participant,
            &Request::Prepare {
                transaction,
                participant: participant.name.clone(),
                intent: base64::engine::general_purpose::STANDARD.encode(intent),
            },
        )?;
        match response {
            Response::Prepared { .. } => Ok(()),
            Response::Error { message, .. } => Err(SonicError::Replication {
                message: format!("`{}` could not prepare: {message}", participant.name),
                outcome_unknown: false,
            }),
            other => Err(unexpected(participant, "prepared", &other)),
        }
    }

    /// Write the coordinator's decision to a participant.
    pub(crate) fn decide(
        participant: &RemoteParticipant,
        transaction: u64,
        record: &[u8],
    ) -> SonicResult<()> {
        let response = exchange(
            participant,
            &Request::Decide {
                transaction,
                record: base64::engine::general_purpose::STANDARD.encode(record),
            },
        )?;
        match response {
            Response::Decided { .. } => Ok(()),
            Response::Error { message, .. } => Err(SonicError::Replication {
                message: format!("`{}` could not record the decision: {message}", participant.name),
                outcome_unknown: true,
            }),
            other => Err(unexpected(participant, "decided", &other)),
        }
    }

    /// Record an abort, which drops the intent.
    pub(crate) fn decide_abort(
        participant: &RemoteParticipant,
        transaction: u64,
        reason: &str,
    ) -> SonicResult<()> {
        let record = DecisionRecord {
            transaction,
            participants: Vec::new(),
            decision: crate::distributed::Decision::Abort {
                reason: reason.to_owned(),
            },
        };
        Self::decide(participant, transaction, &record.encode())
    }

    /// Tell a participant to drop the intent it holds, because the transaction
    /// aborted.
    pub(crate) fn discard_prepared(
        participant: &RemoteParticipant,
        transaction: u64,
    ) -> SonicResult<()> {
        let response = exchange(participant, &Request::DiscardPrepared { transaction })?;
        match response {
            Response::Applied { .. } => Ok(()),
            Response::Error { message, .. } => Err(SonicError::Replication {
                message: format!(
                    "`{}` could not drop the intent: {message}",
                    participant.name
                ),
                outcome_unknown: false,
            }),
            other => Err(unexpected(participant, "discarded", &other)),
        }
    }

    /// Tell a participant to apply the intent it holds.
    pub(crate) fn apply_prepared(
        participant: &RemoteParticipant,
        transaction: u64,
    ) -> SonicResult<()> {
        let response = exchange(participant, &Request::ApplyPrepared { transaction })?;
        match response {
            Response::Applied { .. } => Ok(()),
            Response::Error { message, .. } => Err(SonicError::Replication {
                message: format!("`{}` could not apply the intent: {message}", participant.name),
                outcome_unknown: true,
            }),
            other => Err(unexpected(participant, "applied", &other)),
        }
    }
}

fn unexpected(participant: &RemoteParticipant, expected: &str, response: &Response) -> SonicError {
    SonicError::Replication {
        message: format!(
            "`{}` answered `{response:?}` where `{expected}` was expected",
            participant.name
        ),
        outcome_unknown: true,
    }
}

/// One request and one answer, on a connection of its own.
fn exchange(participant: &RemoteParticipant, request: &Request) -> SonicResult<Response> {
    let mut stream = TcpStream::connect(&participant.address).map_err(|error| {
        SonicError::Replication {
            message: format!("`{}` at {} is unreachable: {error}", participant.name, participant.address),
            outcome_unknown: false,
        }
    })?;
    stream.set_read_timeout(Some(TIMEOUT)).map_err(SonicError::Io)?;
    stream.set_write_timeout(Some(TIMEOUT)).map_err(SonicError::Io)?;
    stream.set_nodelay(true).map_err(SonicError::Io)?;
    let authenticated = round_trip(
        &mut stream,
        &Request::Authenticate {
            token: participant.token.clone(),
        },
    )?;
    if matches!(authenticated, Response::Error { .. }) {
        let message = match authenticated {
            Response::Error { message, .. } => message,
            _ => String::new(),
        };
        return Err(SonicError::Replication {
            message: format!(
                "`{}` refused the coordinator's token: {message}",
                participant.name
            ),
            outcome_unknown: false,
        });
    }
    round_trip(&mut stream, request)
}

fn round_trip(stream: &mut TcpStream, request: &Request) -> SonicResult<Response> {
    let body = encode_request(request)
        .map_err(|error| SonicError::Internal(format!("a request cannot be written: {error}")))?;
    write_frame(stream, &body).map_err(SonicError::Io)?;
    let body = read_frame(stream, sonic_wire::DEFAULT_MAX_FRAME_BYTES).map_err(SonicError::Io)?;
    decode_response(&body)
        .map_err(|error| SonicError::Internal(format!("a response cannot be read: {error}")))
}

