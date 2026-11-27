//! SpydWire frame format and wire messages (`SPD1` JSON and `SPD2` binary).
//!
//! A frame is a 12-byte header followed by the body:
//!
//! ```text
//! +--------+--------+--------+--------+--------+--------+
//! | magic "SPD1"/"SPD2" | body length (u32 BE) | CRC32C (u32 BE) |
//! +--------+--------+--------+--------+--------+--------+
//! ```
//!
//! `"SPD1"` carries a UTF-8 JSON body; `"SPD2"` carries the canonical
//! big-endian binary body documented in [`binary`]. The checksum covers the
//! body only. The reader rejects a frame larger than the configured bound before
//! allocating it, and never trusts a length supplied by the peer.

pub mod binary;

use std::io::{self, Read, Write};

use serde::{Deserialize, Serialize};
use spyd_core::types::datum::Value;

/// The four bytes that identify a SpydWire v1 (`SPD1`) JSON frame.
pub const MAGIC: [u8; 4] = *b"SPD1";
/// The four bytes that identify a SpydWire v2 (`SPD2`) binary frame.
pub const MAGIC_V2: [u8; 4] = *b"SPD2";
/// The size of the frame header in bytes.
pub const HEADER_BYTES: usize = 12;
/// The largest frame body the default server accepts.
pub const DEFAULT_MAX_FRAME_BYTES: usize = 8 * 1024 * 1024;

/// The port a client connects to when its connection string omits one.
pub const DEFAULT_PORT: u16 = 5433;

/// Wire encoding negotiated per frame by its 4-byte magic prefix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireFormat {
    /// Legacy `SPD1` UTF-8 JSON framing.
    Json,
    /// `SPD2` canonical big-endian binary framing.
    Binary,
}

impl WireFormat {
    /// The 4-byte magic header prefix for this format.
    #[inline]
    pub const fn magic(self) -> [u8; 4] {
        match self {
            WireFormat::Json => MAGIC,
            WireFormat::Binary => MAGIC_V2,
        }
    }
}

/// Lifecycle state acknowledged by [`Response::TransactionState`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransactionStatus {
    Begun,
    Committed,
    RolledBack,
}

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
    /// cancellation registry. Parameters are numbered from one in the query.
    Query {
        id: u64,
        sql: String,
        #[serde(default)]
        parameters: Vec<Value>,
    },
    /// Compile and cache a SpydQL statement for repeated parameterized execution.
    PrepareStatement { id: u64, sql: String },
    /// Execute a previously prepared statement handle.
    ExecutePrepared {
        id: u64,
        statement_id: u64,
        #[serde(default)]
        parameters: Vec<Value>,
    },
    /// Release a cached prepared statement handle.
    ClosePrepared { id: u64, statement_id: u64 },
    /// Switch the active database on an open connection.
    UseDatabase { id: u64, database: String },
    /// Begin an explicit interactive transaction on the connection.
    BeginTransaction { id: u64 },
    /// Commit the active transaction on the connection.
    CommitTransaction { id: u64 },
    /// Roll back the active transaction on the connection.
    RollbackTransaction { id: u64 },
    /// Ask the server to stop the query with this identifier.
    ///
    /// A connection reads its next request only after a statement finishes,
    /// so a client stops a running statement from a second connection of the
    /// same user and tenant, naming the statement by a random id.
    Cancel { id: u64 },
    /// A liveness check that needs no SQL.
    Ping,
    /// The catalog this session may see: the JSON document that
    /// `GET /v1/catalog` returns, filtered by the session's privileges.
    Catalog { id: u64 },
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
    /// A prepared statement handle created by [`Request::PrepareStatement`].
    StatementPrepared {
        id: u64,
        statement_id: u64,
        read_only: bool,
        columns: Vec<Column>,
    },
    /// Acknowledgement of [`Request::ClosePrepared`].
    StatementClosed { id: u64, closed: bool },
    /// Acknowledgement of [`Request::UseDatabase`].
    DatabaseSelected { id: u64, database: String },
    /// Acknowledgement of transaction lifecycle transitions.
    TransactionState { id: u64, state: TransactionStatus },
    /// The statement failed. `message` is deliberately bounded by the caller
    /// and never includes the client's token.
    Error {
        id: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        code: Option<String>,
        message: String,
    },
    /// The cancellation registry knows the identifier.
    Cancelled { id: u64, found: bool },
    /// The catalog this session may see, as a JSON document.
    Catalog { id: u64, document: String },
    /// The server is alive.
    Pong,
    /// The participant holds the intent durably and is ready to commit.
    Prepared { transaction: u64 },
    /// The participant recorded the decision.
    Decided { transaction: u64 },
    /// The participant applied the intent.
    Applied { transaction: u64 },
}

const STACK_COALESCE_BYTES: usize = 4096;

/// Write one `SPD1` JSON frame to `writer` in a single coalesced write.
pub fn write_frame<W: Write>(writer: &mut W, body: &[u8]) -> io::Result<()> {
    write_frame_with_magic(writer, &MAGIC, body)
}

/// Write one `SPD2` binary frame to `writer` in a single coalesced write.
pub fn write_frame_v2<W: Write>(writer: &mut W, body: &[u8]) -> io::Result<()> {
    write_frame_with_magic(writer, &MAGIC_V2, body)
}

/// Write one frame with explicit 4-byte `magic` to `writer` in a single write.
pub fn write_frame_with_magic<W: Write>(
    writer: &mut W,
    magic: &[u8; 4],
    body: &[u8],
) -> io::Result<()> {
    if body.len() > u32::MAX as usize {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "a frame body is larger than a u32",
        ));
    }
    let total = HEADER_BYTES + body.len();
    let crc = crc32c::crc32c(body);
    if total <= STACK_COALESCE_BYTES {
        let mut stack = [0u8; STACK_COALESCE_BYTES];
        stack[..4].copy_from_slice(magic);
        stack[4..8].copy_from_slice(&(body.len() as u32).to_be_bytes());
        stack[8..12].copy_from_slice(&crc.to_be_bytes());
        stack[HEADER_BYTES..total].copy_from_slice(body);
        writer.write_all(&stack[..total])?;
    } else {
        let mut frame = Vec::with_capacity(total);
        frame.extend_from_slice(magic);
        frame.extend_from_slice(&(body.len() as u32).to_be_bytes());
        frame.extend_from_slice(&crc.to_be_bytes());
        frame.extend_from_slice(body);
        writer.write_all(&frame)?;
    }
    writer.flush()
}

/// Write the SpydWire header and CRC32C checksum into `frame_buf[..HEADER_BYTES]` in place.
///
/// The caller prepares `frame_buf` with `resize(HEADER_BYTES, 0)` and appends
/// the payload starting at byte `12`.
pub fn finalize_frame_in_place(format: WireFormat, frame_buf: &mut [u8]) -> io::Result<()> {
    if frame_buf.len() < HEADER_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "frame buffer is smaller than the 12-byte header",
        ));
    }
    let body = &frame_buf[HEADER_BYTES..];
    let body_len = u32::try_from(body.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "a frame body is larger than a u32",
        )
    })?;
    let crc = crc32c::crc32c(body);
    let magic = format.magic();
    frame_buf[..4].copy_from_slice(&magic);
    frame_buf[4..8].copy_from_slice(&body_len.to_be_bytes());
    frame_buf[8..12].copy_from_slice(&crc.to_be_bytes());
    Ok(())
}

/// Write a frame whose body already resides in `frame_buf[HEADER_BYTES..]`.
///
/// The caller prepares `frame_buf` with `resize(HEADER_BYTES, 0)` and appends
/// the payload starting at byte `12`. This writes the header in-place and
/// emits a single `write_all` + `flush` with zero extra allocations.
pub fn write_frame_in_place<W: Write>(
    writer: &mut W,
    format: WireFormat,
    frame_buf: &mut [u8],
) -> io::Result<()> {
    finalize_frame_in_place(format, frame_buf)?;
    writer.write_all(frame_buf)?;
    writer.flush()
}

/// Validate a 12-byte SpydWire header against `maximum` and return `(format, body_len, expected_crc)`.
pub fn parse_frame_header(
    header: &[u8; HEADER_BYTES],
    maximum: usize,
) -> io::Result<(WireFormat, usize, u32)> {
    let format = if header[..4] == MAGIC {
        WireFormat::Json
    } else if header[..4] == MAGIC_V2 {
        WireFormat::Binary
    } else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("the frame does not begin with the SpydWire magic: {header:02x?}"),
        ));
    };
    let length = u32::from_be_bytes(header[4..8].try_into().expect("four bytes")) as usize;
    if length > maximum {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("a frame of {length} bytes exceeds the {maximum}-byte bound"),
        ));
    }
    let expected = u32::from_be_bytes(header[8..12].try_into().expect("four bytes"));
    Ok((format, length, expected))
}

/// Verify a frame body's CRC32C checksum against `expected_crc`.
pub fn verify_frame_checksum(body: &[u8], expected_crc: u32) -> io::Result<()> {
    if crc32c::crc32c(body) != expected_crc {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "the frame checksum does not match",
        ));
    }
    Ok(())
}

/// Read one `SPD1` frame, refusing an oversized or damaged body or `SPD2` magic.
pub fn read_frame<R: Read>(reader: &mut R, maximum: usize) -> io::Result<Vec<u8>> {
    let (format, body) = read_frame_versioned(reader, maximum)?;
    if format != WireFormat::Json {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "expected an SPD1 JSON frame, got SPD2 binary frame",
        ));
    }
    Ok(body)
}

/// Read one `SPD1` or `SPD2` frame, refusing an oversized or damaged body.
pub fn read_frame_versioned<R: Read>(
    reader: &mut R,
    maximum: usize,
) -> io::Result<(WireFormat, Vec<u8>)> {
    let mut header = [0u8; HEADER_BYTES];
    reader.read_exact(&mut header)?;
    let (format, length, expected) = parse_frame_header(&header, maximum)?;
    let mut body = vec![0u8; length];
    reader.read_exact(&mut body)?;
    verify_frame_checksum(&body, expected)?;
    Ok((format, body))
}

/// Encode a request body as `SPD1` JSON.
pub fn encode_request(request: &Request) -> Result<Vec<u8>, serde_json::Error> {
    serde_json::to_vec(request)
}

/// Decode a `SPD1` JSON request body.
pub fn decode_request(body: &[u8]) -> Result<Request, serde_json::Error> {
    serde_json::from_slice(body)
}

/// Encode a response body as `SPD1` JSON.
pub fn encode_response(response: &Response) -> Result<Vec<u8>, serde_json::Error> {
    serde_json::to_vec(response)
}

/// Decode a `SPD1` JSON response body.
pub fn decode_response(body: &[u8]) -> Result<Response, serde_json::Error> {
    serde_json::from_slice(body)
}

/// Encode a request body as `SPD2` binary.
pub fn encode_request_v2(request: &Request) -> Result<Vec<u8>, binary::BinaryError> {
    let mut out = Vec::with_capacity(128);
    binary::encode_request_into(&mut out, request)?;
    Ok(out)
}

/// Decode a `SPD2` binary request body.
pub fn decode_request_v2(body: &[u8]) -> Result<Request, binary::BinaryError> {
    binary::decode_request(body)
}

/// Encode a response body as `SPD2` binary.
pub fn encode_response_v2(response: &Response) -> Result<Vec<u8>, binary::BinaryError> {
    let mut out = Vec::with_capacity(128);
    binary::encode_response_into(&mut out, response)?;
    Ok(out)
}

/// Decode a `SPD2` binary response body.
pub fn decode_response_v2(body: &[u8]) -> Result<Response, binary::BinaryError> {
    binary::decode_response(body)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn coalesced_v1_and_v2_frames_round_trip() {
        let mut wire = Vec::new();
        let req = Request::Query {
            id: 42,
            sql: "items | where id == $1".to_owned(),
            parameters: vec![Value::U64(u64::MAX), Value::Text("Ada".into())],
        };
        let body = encode_request_v2(&req).unwrap();
        write_frame_v2(&mut wire, &body).unwrap();

        let (format, decoded_body) =
            read_frame_versioned(&mut wire.as_slice(), 1024 * 1024).unwrap();
        assert_eq!(format, WireFormat::Binary);
        let decoded = decode_request_v2(&decoded_body).unwrap();
        match decoded {
            Request::Query {
                id,
                sql,
                parameters,
            } => {
                assert_eq!(id, 42);
                assert_eq!(sql, "items | where id == $1");
                assert_eq!(
                    parameters,
                    vec![Value::U64(u64::MAX), Value::Text("Ada".into())]
                );
            }
            other => panic!("unexpected decoded request: {other:?}"),
        }
    }

    #[test]
    fn binary_codec_round_trips_all_messages_and_values() {
        let requests = vec![
            Request::Authenticate {
                token: "secret".into(),
            },
            Request::AuthenticatePassword {
                user: "app".into(),
                password: "pw".into(),
            },
            Request::AuthenticateKerberos {
                ap_req: "YII=".into(),
            },
            Request::StartScram {
                user: "alice".into(),
                client_first: "n=alice,r=123".into(),
            },
            Request::ScramProof {
                proof: "abc".into(),
                client_final: "c=biws,r=123".into(),
            },
            Request::Ping,
            Request::Cancel { id: 99 },
            Request::Catalog { id: 98 },
            Request::PrepareStatement {
                id: 7,
                sql: "items | get id=$1".into(),
            },
            Request::ExecutePrepared {
                id: 8,
                statement_id: 77,
                parameters: vec![
                    Value::Null,
                    Value::Bool(true),
                    Value::Bool(false),
                    Value::U8(255),
                    Value::U16(65535),
                    Value::U32(4_000_000_000),
                    Value::U64(u64::MAX),
                    Value::I8(-5),
                    Value::I16(-300),
                    Value::I32(i32::MIN),
                    Value::I64(i64::MIN),
                    Value::F32(1.25),
                    Value::F64(3.5),
                    Value::Decimal {
                        mantissa: -123_456,
                        scale: 2,
                    },
                    Value::String("str".into()),
                    Value::Text("txt".into()),
                    Value::Bytes(Arc::from(&[0u8, 1, 255][..])),
                    Value::Timestamp(1_767_323_045_123_456),
                    Value::Date(20_000),
                    Value::Uuid([1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]),
                    Value::Json(serde_json::json!({"ok": true})),
                    Value::Vector(Arc::from(&[0.5f32, -0.5][..])),
                    Value::GeoPoint {
                        lat: 23.8,
                        lng: 90.4,
                    },
                    Value::Enum(2),
                    Value::Array(Arc::from(vec![Value::U64(1), Value::Null])),
                ],
            },
            Request::ClosePrepared {
                id: 9,
                statement_id: 77,
            },
            Request::UseDatabase {
                id: 10,
                database: "analytics".into(),
            },
            Request::BeginTransaction { id: 11 },
            Request::CommitTransaction { id: 12 },
            Request::RollbackTransaction { id: 13 },
            Request::Prepare {
                transaction: 5,
                participant: "left".into(),
                intent: "aW50ZW50".into(),
            },
            Request::Decide {
                transaction: 5,
                record: "cmVj".into(),
            },
            Request::ApplyPrepared { transaction: 5 },
            Request::DiscardPrepared { transaction: 5 },
        ];
        for req in requests {
            let encoded = encode_request_v2(&req).unwrap();
            let decoded = decode_request_v2(&encoded).unwrap();
            assert_eq!(
                serde_json::to_value(&req).unwrap(),
                serde_json::to_value(&decoded).unwrap()
            );
        }

        let responses = vec![
            Response::Authenticated { user: "app".into() },
            Response::ScramChallenge {
                server_first: "r=1,s=2,i=4096".into(),
            },
            Response::ScramAuthenticated {
                user: "alice".into(),
                server_final: "v=sig".into(),
            },
            Response::Pong,
            Response::Catalog {
                id: 98,
                document: "{\"collections\":[]}".into(),
            },
            Response::Cancelled { id: 9, found: true },
            Response::Error {
                id: Some(10),
                code: Some("query_error".into()),
                message: "bad".into(),
            },
            Response::Error {
                id: None,
                code: None,
                message: "auth failed".into(),
            },
            Response::StatementPrepared {
                id: 11,
                statement_id: 123,
                read_only: true,
                columns: vec![Column {
                    name: "id".into(),
                    data_type: "U64".into(),
                }],
            },
            Response::StatementClosed {
                id: 12,
                closed: true,
            },
            Response::DatabaseSelected {
                id: 13,
                database: "analytics".into(),
            },
            Response::TransactionState {
                id: 14,
                state: TransactionStatus::Committed,
            },
            Response::Prepared { transaction: 5 },
            Response::Decided { transaction: 5 },
            Response::Applied { transaction: 5 },
        ];
        for resp in responses {
            let encoded = encode_response_v2(&resp).unwrap();
            let decoded = decode_response_v2(&encoded).unwrap();
            assert_eq!(
                serde_json::to_value(&resp).unwrap(),
                serde_json::to_value(&decoded).unwrap()
            );
        }
    }

    #[test]
    fn binary_codec_rejects_malformed_and_oversized_inputs() {
        // Trailing bytes rejected.
        let mut ping = encode_request_v2(&Request::Ping).unwrap();
        ping.push(0x00);
        assert!(decode_request_v2(&ping).is_err());

        // Deep nesting > 32 rejected.
        let mut nested = Value::Null;
        for _ in 0..=binary::MAX_BINARY_DEPTH {
            nested = Value::Array(Arc::from(vec![nested]));
        }
        let mut deep_body = Vec::new();
        binary::encode_value_into(&mut deep_body, &nested).unwrap();
        let req = Request::Query {
            id: 1,
            sql: "x".into(),
            parameters: vec![nested],
        };
        let deep_req = encode_request_v2(&req).unwrap();
        assert!(decode_request_v2(&deep_req).is_err());

        // Oversized header rejected before allocation.
        let mut fake = Vec::new();
        fake.extend_from_slice(&MAGIC_V2);
        fake.extend_from_slice(&2_000_000_000u32.to_be_bytes());
        fake.extend_from_slice(&0u32.to_be_bytes());
        assert!(read_frame_versioned(&mut fake.as_slice(), 1024 * 1024).is_err());

        // Bad bool byte (2) rejected.
        let bad_bool_res = vec![
            0x85, // Cancelled
            0, 0, 0, 0, 0, 0, 0, 1, // id
            2, // invalid bool
        ];
        assert!(decode_response_v2(&bad_bool_res).is_err());
    }
}
