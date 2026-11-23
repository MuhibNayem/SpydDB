//! SonicWire frame format and wire messages.
//!
//! A frame is a 12-byte header followed by a JSON body:
//!
//! ```text
//! +--------+--------+--------+--------+--------+--------+
//! | magic "SNC1"    | body length (u32 BE) | CRC32C (u32 BE) |
//! +--------+--------+--------+--------+--------+--------+
//! ```
//!
//! The checksum covers the body only. The reader rejects a frame that is
//! larger than the configured bound before allocating it, and it never trusts
//! a length supplied by the peer. Authentication is a message in the protocol,
//! not a TCP-level convention, so a proxy or a test can speak the same wire
//! format without special cases.

use std::io::{self, Read, Write};

use serde::{Deserialize, Serialize};
use sonic_core::types::datum::Value;

/// The four bytes that identify a SonicWire frame.
pub const MAGIC: [u8; 4] = *b"SNC1";
/// The size of the frame header in bytes.
pub const HEADER_BYTES: usize = 12;
/// The largest frame body the default server accepts.
pub const DEFAULT_MAX_FRAME_BYTES: usize = 8 * 1024 * 1024;

/// The port a client connects to when its connection string omits one.
pub const DEFAULT_PORT: u16 = 5433;

/// A request from a client.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Request {
    /// Prove possession of a configured token, a minted session token, or a
    /// federated JWT.
    Authenticate { token: String },
    /// Prove a username and a password. The password is a static token for a
    /// local user, a directory password for an LDAP/AD user, or a bearer
    /// credential, in that order.
    AuthenticatePassword { user: String, password: String },
    /// Present a Kerberos AP-REQ (optionally GSS-wrapped). `ap_req` is base64
    /// so the frame stays JSON.
    AuthenticateKerberos { ap_req: String },
    /// Begin SCRAM-SHA-256. `client_first` is the bare
    /// `n=<user>,r=<nonce>` message.
    StartScram { user: String, client_first: String },
    /// Finish SCRAM with the base64 proof and the final message without its
    /// `,p=<proof>` suffix.
    ScramProof { proof: String, client_final: String },
    /// Run one statement. `id` is chosen by the client and is used by the
    /// cancellation registry. Parameters are numbered from one in the SQL.
    Query {
        id: u64,
        sql: String,
        #[serde(default)]
        parameters: Vec<Value>,
    },
    /// Ask the server to stop the query with this identifier.
    Cancel { id: u64 },
    /// A liveness check that needs no SQL.
    Ping,
    /// Prepare a participant in a distributed transaction.
    ///
    /// `transaction` is the coordinator's identifier, and `intent` is the
    /// prepared write set, base64-encoded because the frame is JSON. `decision`
    /// is what the coordinator already decided, or absent on the first prepare.
    /// A participant answers with [`Response::Prepared`].
    Prepare {
        transaction: u64,
        participant: String,
        intent: String,
    },
    /// Record the coordinator's decision for a distributed transaction.
    ///
    /// The participant writes it durably, so a restart reads the answer rather
    /// than guessing, and answers [`Response::Decided`].
    Decide {
        transaction: u64,
        #[serde(default)]
        record: String,
    },
    /// Apply a prepared intent whose decision is commit.
    ///
    /// The participant applies the intent against the snapshot it prepared at,
    /// so a prepare that became stale is refused rather than overwriting a newer
    /// value, and answers [`Response::Applied`].
    ApplyPrepared { transaction: u64 },
    /// Drop a prepared intent whose decision is abort.
    ///
    /// A participant that kept one would hold a write nobody will ever apply,
    /// which is a transaction in limbo that an operator would see in the store.
    DiscardPrepared { transaction: u64 },
}

/// A column description in a query response.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Column {
    /// The column name as the engine reports it.
    pub name: String,
    /// The engine's display name for the column type.
    pub data_type: String,
}

/// A response to one request.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Response {
    /// The token was accepted.
    Authenticated { user: String },
    /// SCRAM challenge with the server-first message.
    ScramChallenge { server_first: String },
    /// SCRAM completed and the server signature is included for verification.
    ScramAuthenticated { user: String, server_final: String },
    /// A successful statement.
    Result {
        id: u64,
        columns: Vec<Column>,
        rows: Vec<Vec<Value>>,
        affected: u64,
        message: Option<String>,
    },
    /// The statement failed. `message` is deliberately bounded by the caller
    /// and never includes the client's token.
    Error { id: Option<u64>, message: String },
    /// The cancellation registry knows the identifier.
    Cancelled { id: u64, found: bool },
    /// The server is alive.
    Pong,
    /// The participant holds the intent durably and is ready to commit.
    Prepared { transaction: u64 },
    /// The participant recorded the decision.
    Decided { transaction: u64 },
    /// The participant applied the intent.
    Applied { transaction: u64 },
}

/// Write one frame to `writer`.
pub fn write_frame<W: Write>(writer: &mut W, body: &[u8]) -> io::Result<()> {
    if body.len() > u32::MAX as usize {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "a frame body is larger than a u32",
        ));
    }
    let mut header = [0u8; HEADER_BYTES];
    header[..4].copy_from_slice(&MAGIC);
    header[4..8].copy_from_slice(&(body.len() as u32).to_be_bytes());
    header[8..12].copy_from_slice(&crc32c::crc32c(body).to_be_bytes());
    writer.write_all(&header)?;
    writer.write_all(body)?;
    writer.flush()
}

/// Read one frame, refusing an oversized or damaged body.
pub fn read_frame<R: Read>(reader: &mut R, maximum: usize) -> io::Result<Vec<u8>> {
    let mut header = [0u8; HEADER_BYTES];
    reader.read_exact(&mut header)?;
    if header[..4] != MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("the frame does not begin with the SonicWire magic: {header:02x?}"),
        ));
    }
    let length = u32::from_be_bytes(header[4..8].try_into().expect("four bytes")) as usize;
    if length > maximum {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("a frame of {length} bytes exceeds the {maximum}-byte bound"),
        ));
    }
    let expected = u32::from_be_bytes(header[8..12].try_into().expect("four bytes"));
    let mut body = vec![0u8; length];
    reader.read_exact(&mut body)?;
    if crc32c::crc32c(&body) != expected {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "the frame checksum does not match",
        ));
    }
    Ok(body)
}

/// Encode a request body.
pub fn encode_request(request: &Request) -> Result<Vec<u8>, serde_json::Error> {
    serde_json::to_vec(request)
}

/// Decode a request body.
pub fn decode_request(body: &[u8]) -> Result<Request, serde_json::Error> {
    serde_json::from_slice(body)
}

/// Encode a response body.
pub fn encode_response(response: &Response) -> Result<Vec<u8>, serde_json::Error> {
    serde_json::to_vec(response)
}

/// Decode a response body.
pub fn decode_response(body: &[u8]) -> Result<Response, serde_json::Error> {
    serde_json::from_slice(body)
}
