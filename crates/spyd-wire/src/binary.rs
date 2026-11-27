//! Canonical SpydWire v2 (`SPD2`) binary codec.
//!
//! All integers and floating-point values are big-endian (network byte order).
//! Every length prefix is bounds-checked against remaining bytes before
//! allocating, recursion depth is capped at [`MAX_BINARY_DEPTH`], and trailing
//! bytes after a message are refused.

use std::fmt;
use std::sync::Arc;

use spyd_core::types::datum::Value;

use crate::{Column, Request, Response, TransactionStatus};

/// Maximum recursion depth allowed for nested `Value::Array` values.
pub const MAX_BINARY_DEPTH: usize = 32;

/// Maximum Decimal scale supported by SpydDB.
const MAX_DECIMAL_SCALE: u8 = 38;

/// An error while decoding an `SPD2` binary payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BinaryError {
    message: String,
}

impl BinaryError {
    fn new(message: impl Into<String>) -> BinaryError {
        BinaryError {
            message: message.into(),
        }
    }
}

impl fmt::Display for BinaryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for BinaryError {}

// Request opcodes.
const REQ_AUTHENTICATE: u8 = 0x01;
const REQ_AUTHENTICATE_PASSWORD: u8 = 0x02;
const REQ_AUTHENTICATE_KERBEROS: u8 = 0x03;
const REQ_START_SCRAM: u8 = 0x04;
const REQ_SCRAM_PROOF: u8 = 0x05;
const REQ_PING: u8 = 0x10;
const REQ_CANCEL: u8 = 0x11;
const REQ_QUERY: u8 = 0x12;
const REQ_PREPARE_STATEMENT: u8 = 0x13;
const REQ_EXECUTE_PREPARED: u8 = 0x14;
const REQ_CLOSE_PREPARED: u8 = 0x15;
const REQ_USE_DATABASE: u8 = 0x16;
const REQ_BEGIN_TRANSACTION: u8 = 0x17;
const REQ_COMMIT_TRANSACTION: u8 = 0x18;
const REQ_ROLLBACK_TRANSACTION: u8 = 0x19;
const REQ_CATALOG: u8 = 0x1A;
const REQ_PREPARE_2PC: u8 = 0x20;
const REQ_DECIDE_2PC: u8 = 0x21;
const REQ_APPLY_PREPARED_2PC: u8 = 0x22;
const REQ_DISCARD_PREPARED_2PC: u8 = 0x23;

// Response opcodes.
const RESP_AUTHENTICATED: u8 = 0x81;
const RESP_SCRAM_CHALLENGE: u8 = 0x82;
const RESP_SCRAM_AUTHENTICATED: u8 = 0x83;
const RESP_PONG: u8 = 0x84;
const RESP_CANCELLED: u8 = 0x85;
const RESP_ERROR: u8 = 0x86;
const RESP_RESULT: u8 = 0x87;
const RESP_STATEMENT_PREPARED: u8 = 0x88;
const RESP_STATEMENT_CLOSED: u8 = 0x89;
const RESP_DATABASE_SELECTED: u8 = 0x8A;
const RESP_TRANSACTION_STATE: u8 = 0x8B;
const RESP_CATALOG: u8 = 0x8C;
const RESP_PREPARED_2PC: u8 = 0x90;
const RESP_DECIDED_2PC: u8 = 0x91;
const RESP_APPLIED_2PC: u8 = 0x92;

// Value tags.
const VAL_NULL: u8 = 0x00;
const VAL_BOOL: u8 = 0x01;
const VAL_U8: u8 = 0x02;
const VAL_U16: u8 = 0x03;
const VAL_U32: u8 = 0x04;
const VAL_U64: u8 = 0x05;
const VAL_I8: u8 = 0x06;
const VAL_I16: u8 = 0x07;
const VAL_I32: u8 = 0x08;
const VAL_I64: u8 = 0x09;
const VAL_F32: u8 = 0x0A;
const VAL_F64: u8 = 0x0B;
const VAL_DECIMAL: u8 = 0x0C;
const VAL_STRING: u8 = 0x0D;
const VAL_TEXT: u8 = 0x0E;
const VAL_BYTES: u8 = 0x0F;
const VAL_TIMESTAMP: u8 = 0x10;
const VAL_DATE: u8 = 0x11;
const VAL_UUID: u8 = 0x12;
const VAL_JSON: u8 = 0x13;
const VAL_VECTOR: u8 = 0x14;
const VAL_GEO_POINT: u8 = 0x15;
const VAL_ENUM: u8 = 0x16;
const VAL_ARRAY: u8 = 0x17;
const VAL_JSON_FALLBACK: u8 = 0x18;

#[inline]
fn push_str(out: &mut Vec<u8>, value: &str) -> Result<(), BinaryError> {
    let len = u32::try_from(value.len())
        .map_err(|_| BinaryError::new("string exceeds u32 maximum length"))?;
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(value.as_bytes());
    Ok(())
}

#[inline]
fn push_bytes(out: &mut Vec<u8>, value: &[u8]) -> Result<(), BinaryError> {
    let len = u32::try_from(value.len())
        .map_err(|_| BinaryError::new("byte buffer exceeds u32 maximum length"))?;
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(value);
    Ok(())
}

#[inline]
fn push_u32_len(out: &mut Vec<u8>, len: usize, what: &str) -> Result<(), BinaryError> {
    let count =
        u32::try_from(len).map_err(|_| BinaryError::new(format!("{what} exceeds u32 length")))?;
    out.extend_from_slice(&count.to_be_bytes());
    Ok(())
}

/// Append a [`Value`] in `SPD2` binary format.
pub fn encode_value_into(out: &mut Vec<u8>, value: &Value) -> Result<(), BinaryError> {
    match value {
        Value::Null => out.push(VAL_NULL),
        Value::Bool(b) => {
            out.push(VAL_BOOL);
            out.push(u8::from(*b));
        }
        Value::U8(v) => {
            out.push(VAL_U8);
            out.push(*v);
        }
        Value::U16(v) => {
            out.push(VAL_U16);
            out.extend_from_slice(&v.to_be_bytes());
        }
        Value::U32(v) => {
            out.push(VAL_U32);
            out.extend_from_slice(&v.to_be_bytes());
        }
        Value::U64(v) => {
            out.push(VAL_U64);
            out.extend_from_slice(&v.to_be_bytes());
        }
        Value::I8(v) => {
            out.push(VAL_I8);
            out.push(*v as u8);
        }
        Value::I16(v) => {
            out.push(VAL_I16);
            out.extend_from_slice(&v.to_be_bytes());
        }
        Value::I32(v) => {
            out.push(VAL_I32);
            out.extend_from_slice(&v.to_be_bytes());
        }
        Value::I64(v) => {
            out.push(VAL_I64);
            out.extend_from_slice(&v.to_be_bytes());
        }
        Value::F32(v) => {
            out.push(VAL_F32);
            out.extend_from_slice(&v.to_bits().to_be_bytes());
        }
        Value::F64(v) => {
            out.push(VAL_F64);
            out.extend_from_slice(&v.to_bits().to_be_bytes());
        }
        Value::Decimal { mantissa, scale } => {
            out.push(VAL_DECIMAL);
            out.extend_from_slice(&mantissa.to_be_bytes());
            out.push(*scale);
        }
        Value::String(s) => {
            out.push(VAL_STRING);
            push_str(out, s)?;
        }
        Value::Text(s) => {
            out.push(VAL_TEXT);
            push_str(out, s)?;
        }
        Value::Bytes(b) => {
            out.push(VAL_BYTES);
            push_bytes(out, b)?;
        }
        Value::Timestamp(micros) => {
            out.push(VAL_TIMESTAMP);
            out.extend_from_slice(&micros.to_be_bytes());
        }
        Value::Date(days) => {
            out.push(VAL_DATE);
            out.extend_from_slice(&days.to_be_bytes());
        }
        Value::Uuid(bytes) => {
            out.push(VAL_UUID);
            out.extend_from_slice(bytes);
        }
        Value::Json(doc) => {
            out.push(VAL_JSON);
            let encoded = serde_json::to_string(doc)
                .map_err(|error| BinaryError::new(format!("cannot encode Json value: {error}")))?;
            push_str(out, &encoded)?;
        }
        Value::Vector(items) => {
            out.push(VAL_VECTOR);
            push_u32_len(out, items.len(), "vector dimension count")?;
            for &item in items.iter() {
                out.extend_from_slice(&item.to_bits().to_be_bytes());
            }
        }
        Value::GeoPoint { lat, lng } => {
            out.push(VAL_GEO_POINT);
            out.extend_from_slice(&lat.to_bits().to_be_bytes());
            out.extend_from_slice(&lng.to_bits().to_be_bytes());
        }
        Value::Enum(idx) => {
            out.push(VAL_ENUM);
            out.extend_from_slice(&idx.to_be_bytes());
        }
        Value::Array(items) => {
            out.push(VAL_ARRAY);
            push_u32_len(out, items.len(), "array length")?;
            for item in items.iter() {
                encode_value_into(out, item)?;
            }
        }
        other => {
            out.push(VAL_JSON_FALLBACK);
            let encoded = serde_json::to_vec(other).map_err(|error| {
                BinaryError::new(format!("cannot encode extended value: {error}"))
            })?;
            push_bytes(out, &encoded)?;
        }
    }
    Ok(())
}

/// Encode a [`Request`] directly into `out` (appending).
pub fn encode_request_into(out: &mut Vec<u8>, request: &Request) -> Result<(), BinaryError> {
    match request {
        Request::Authenticate { token } => {
            out.push(REQ_AUTHENTICATE);
            push_str(out, token)?;
        }
        Request::AuthenticatePassword { user, password } => {
            out.push(REQ_AUTHENTICATE_PASSWORD);
            push_str(out, user)?;
            push_str(out, password)?;
        }
        Request::AuthenticateKerberos { ap_req } => {
            out.push(REQ_AUTHENTICATE_KERBEROS);
            push_str(out, ap_req)?;
        }
        Request::StartScram { user, client_first } => {
            out.push(REQ_START_SCRAM);
            push_str(out, user)?;
            push_str(out, client_first)?;
        }
        Request::ScramProof {
            proof,
            client_final,
        } => {
            out.push(REQ_SCRAM_PROOF);
            push_str(out, proof)?;
            push_str(out, client_final)?;
        }
        Request::Ping => {
            out.push(REQ_PING);
        }
        Request::Cancel { id } => {
            out.push(REQ_CANCEL);
            out.extend_from_slice(&id.to_be_bytes());
        }
        Request::Catalog { id } => {
            out.push(REQ_CATALOG);
            out.extend_from_slice(&id.to_be_bytes());
        }
        Request::Query {
            id,
            sql,
            parameters,
        } => {
            out.push(REQ_QUERY);
            out.extend_from_slice(&id.to_be_bytes());
            push_str(out, sql)?;
            push_u32_len(out, parameters.len(), "parameter count")?;
            for value in parameters {
                encode_value_into(out, value)?;
            }
        }
        Request::PrepareStatement { id, sql } => {
            out.push(REQ_PREPARE_STATEMENT);
            out.extend_from_slice(&id.to_be_bytes());
            push_str(out, sql)?;
        }
        Request::ExecutePrepared {
            id,
            statement_id,
            parameters,
        } => {
            out.push(REQ_EXECUTE_PREPARED);
            out.extend_from_slice(&id.to_be_bytes());
            out.extend_from_slice(&statement_id.to_be_bytes());
            push_u32_len(out, parameters.len(), "parameter count")?;
            for value in parameters {
                encode_value_into(out, value)?;
            }
        }
        Request::ClosePrepared { id, statement_id } => {
            out.push(REQ_CLOSE_PREPARED);
            out.extend_from_slice(&id.to_be_bytes());
            out.extend_from_slice(&statement_id.to_be_bytes());
        }
        Request::UseDatabase { id, database } => {
            out.push(REQ_USE_DATABASE);
            out.extend_from_slice(&id.to_be_bytes());
            push_str(out, database)?;
        }
        Request::BeginTransaction { id } => {
            out.push(REQ_BEGIN_TRANSACTION);
            out.extend_from_slice(&id.to_be_bytes());
        }
        Request::CommitTransaction { id } => {
            out.push(REQ_COMMIT_TRANSACTION);
            out.extend_from_slice(&id.to_be_bytes());
        }
        Request::RollbackTransaction { id } => {
            out.push(REQ_ROLLBACK_TRANSACTION);
            out.extend_from_slice(&id.to_be_bytes());
        }
        Request::Prepare {
            transaction,
            participant,
            intent,
        } => {
            out.push(REQ_PREPARE_2PC);
            out.extend_from_slice(&transaction.to_be_bytes());
            push_str(out, participant)?;
            push_str(out, intent)?;
        }
        Request::Decide {
            transaction,
            record,
        } => {
            out.push(REQ_DECIDE_2PC);
            out.extend_from_slice(&transaction.to_be_bytes());
            push_str(out, record)?;
        }
        Request::ApplyPrepared { transaction } => {
            out.push(REQ_APPLY_PREPARED_2PC);
            out.extend_from_slice(&transaction.to_be_bytes());
        }
        Request::DiscardPrepared { transaction } => {
            out.push(REQ_DISCARD_PREPARED_2PC);
            out.extend_from_slice(&transaction.to_be_bytes());
        }
    }
    Ok(())
}

/// Encode a [`Response`] directly into `out` (appending).
pub fn encode_response_into(out: &mut Vec<u8>, response: &Response) -> Result<(), BinaryError> {
    match response {
        Response::Authenticated { user } => {
            out.push(RESP_AUTHENTICATED);
            push_str(out, user)?;
        }
        Response::ScramChallenge { server_first } => {
            out.push(RESP_SCRAM_CHALLENGE);
            push_str(out, server_first)?;
        }
        Response::ScramAuthenticated { user, server_final } => {
            out.push(RESP_SCRAM_AUTHENTICATED);
            push_str(out, user)?;
            push_str(out, server_final)?;
        }
        Response::Pong => {
            out.push(RESP_PONG);
        }
        Response::Cancelled { id, found } => {
            out.push(RESP_CANCELLED);
            out.extend_from_slice(&id.to_be_bytes());
            out.push(u8::from(*found));
        }
        Response::Catalog { id, document } => {
            out.push(RESP_CATALOG);
            out.extend_from_slice(&id.to_be_bytes());
            push_str(out, document)?;
        }
        Response::Error { id, code, message } => {
            out.push(RESP_ERROR);
            match id {
                Some(id) => {
                    out.push(1);
                    out.extend_from_slice(&id.to_be_bytes());
                }
                None => out.push(0),
            }
            push_str(out, code.as_deref().unwrap_or(""))?;
            push_str(out, message)?;
        }
        Response::Result {
            id,
            columns,
            rows,
            affected,
            message,
        } => encode_result_fields_into(out, *id, *affected, message.as_deref(), columns, rows)?,
        Response::StatementPrepared {
            id,
            statement_id,
            read_only,
            columns,
        } => {
            out.push(RESP_STATEMENT_PREPARED);
            out.extend_from_slice(&id.to_be_bytes());
            out.extend_from_slice(&statement_id.to_be_bytes());
            out.push(u8::from(*read_only));
            push_u32_len(out, columns.len(), "column count")?;
            for column in columns {
                push_str(out, &column.name)?;
                push_str(out, &column.data_type)?;
            }
        }
        Response::StatementClosed { id, closed } => {
            out.push(RESP_STATEMENT_CLOSED);
            out.extend_from_slice(&id.to_be_bytes());
            out.push(u8::from(*closed));
        }
        Response::DatabaseSelected { id, database } => {
            out.push(RESP_DATABASE_SELECTED);
            out.extend_from_slice(&id.to_be_bytes());
            push_str(out, database)?;
        }
        Response::TransactionState { id, state } => {
            out.push(RESP_TRANSACTION_STATE);
            out.extend_from_slice(&id.to_be_bytes());
            out.push(match state {
                TransactionStatus::Begun => 1,
                TransactionStatus::Committed => 2,
                TransactionStatus::RolledBack => 3,
            });
        }
        Response::Prepared { transaction } => {
            out.push(RESP_PREPARED_2PC);
            out.extend_from_slice(&transaction.to_be_bytes());
        }
        Response::Decided { transaction } => {
            out.push(RESP_DECIDED_2PC);
            out.extend_from_slice(&transaction.to_be_bytes());
        }
        Response::Applied { transaction } => {
            out.push(RESP_APPLIED_2PC);
            out.extend_from_slice(&transaction.to_be_bytes());
        }
    }
    Ok(())
}

/// Encode a `Response::Result` payload directly from prebuilt columns and rows
/// into `out` without cloning rows or columns first.
pub fn encode_result_fields_into(
    out: &mut Vec<u8>,
    id: u64,
    affected: u64,
    message: Option<&str>,
    columns: &[Column],
    rows: &[Vec<Value>],
) -> Result<(), BinaryError> {
    out.push(RESP_RESULT);
    out.extend_from_slice(&id.to_be_bytes());
    out.extend_from_slice(&affected.to_be_bytes());
    match message {
        Some(message) => {
            out.push(1);
            push_str(out, message)?;
        }
        None => out.push(0),
    }
    push_u32_len(out, columns.len(), "column count")?;
    for column in columns {
        push_str(out, &column.name)?;
        push_str(out, &column.data_type)?;
    }
    push_u32_len(out, rows.len(), "row count")?;
    for row in rows {
        push_u32_len(out, row.len(), "cell count")?;
        for cell in row {
            encode_value_into(out, cell)?;
        }
    }
    Ok(())
}

struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Reader<'a> {
        Reader { bytes, pos: 0 }
    }

    #[inline]
    fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.pos)
    }

    #[inline]
    fn take(&mut self, n: usize) -> Result<&'a [u8], BinaryError> {
        let end = self
            .pos
            .checked_add(n)
            .ok_or_else(|| BinaryError::new("binary offset overflow"))?;
        if end > self.bytes.len() {
            return Err(BinaryError::new(format!(
                "truncated binary frame: need {n} bytes, have {}",
                self.remaining()
            )));
        }
        let slice = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    #[inline]
    fn read_u8(&mut self) -> Result<u8, BinaryError> {
        Ok(self.take(1)?[0])
    }

    #[inline]
    fn read_bool(&mut self) -> Result<bool, BinaryError> {
        match self.read_u8()? {
            0 => Ok(false),
            1 => Ok(true),
            other => Err(BinaryError::new(format!("invalid boolean byte {other}"))),
        }
    }

    #[inline]
    fn read_u16(&mut self) -> Result<u16, BinaryError> {
        let b = self.take(2)?;
        Ok(u16::from_be_bytes([b[0], b[1]]))
    }

    #[inline]
    fn read_i16(&mut self) -> Result<i16, BinaryError> {
        let b = self.take(2)?;
        Ok(i16::from_be_bytes([b[0], b[1]]))
    }

    #[inline]
    fn read_u32(&mut self) -> Result<u32, BinaryError> {
        let b = self.take(4)?;
        Ok(u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    #[inline]
    fn read_i32(&mut self) -> Result<i32, BinaryError> {
        let b = self.take(4)?;
        Ok(i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    #[inline]
    fn read_u64(&mut self) -> Result<u64, BinaryError> {
        let b = self.take(8)?;
        Ok(u64::from_be_bytes(b.try_into().expect("8 bytes")))
    }

    #[inline]
    fn read_i64(&mut self) -> Result<i64, BinaryError> {
        let b = self.take(8)?;
        Ok(i64::from_be_bytes(b.try_into().expect("8 bytes")))
    }

    #[inline]
    fn read_i128(&mut self) -> Result<i128, BinaryError> {
        let b = self.take(16)?;
        Ok(i128::from_be_bytes(b.try_into().expect("16 bytes")))
    }

    #[inline]
    fn read_f32(&mut self) -> Result<f32, BinaryError> {
        Ok(f32::from_bits(self.read_u32()?))
    }

    #[inline]
    fn read_f64(&mut self) -> Result<f64, BinaryError> {
        Ok(f64::from_bits(self.read_u64()?))
    }

    #[inline]
    fn read_count(&mut self, min_bytes_per_item: usize) -> Result<usize, BinaryError> {
        let count = self.read_u32()? as usize;
        let required = count
            .checked_mul(min_bytes_per_item)
            .ok_or_else(|| BinaryError::new("count overflows address space"))?;
        if required > self.remaining() {
            return Err(BinaryError::new(format!(
                "declared count {count} requires {required} bytes, only {} remain",
                self.remaining()
            )));
        }
        Ok(count)
    }

    fn read_str(&mut self) -> Result<String, BinaryError> {
        let len = self.read_u32()? as usize;
        let bytes = self.take(len)?;
        std::str::from_utf8(bytes)
            .map(str::to_owned)
            .map_err(|error| BinaryError::new(format!("invalid UTF-8 string: {error}")))
    }

    fn read_bytes(&mut self) -> Result<&'a [u8], BinaryError> {
        let len = self.read_u32()? as usize;
        self.take(len)
    }

    fn read_value(&mut self, depth: usize) -> Result<Value, BinaryError> {
        if depth > MAX_BINARY_DEPTH {
            return Err(BinaryError::new(format!(
                "binary value nesting exceeds maximum depth {MAX_BINARY_DEPTH}"
            )));
        }
        let tag = self.read_u8()?;
        match tag {
            VAL_NULL => Ok(Value::Null),
            VAL_BOOL => Ok(Value::Bool(self.read_bool()?)),
            VAL_U8 => Ok(Value::U8(self.read_u8()?)),
            VAL_U16 => Ok(Value::U16(self.read_u16()?)),
            VAL_U32 => Ok(Value::U32(self.read_u32()?)),
            VAL_U64 => Ok(Value::U64(self.read_u64()?)),
            VAL_I8 => Ok(Value::I8(self.read_u8()? as i8)),
            VAL_I16 => Ok(Value::I16(self.read_i16()?)),
            VAL_I32 => Ok(Value::I32(self.read_i32()?)),
            VAL_I64 => Ok(Value::I64(self.read_i64()?)),
            VAL_F32 => Ok(Value::F32(self.read_f32()?)),
            VAL_F64 => Ok(Value::F64(self.read_f64()?)),
            VAL_DECIMAL => {
                let mantissa = self.read_i128()?;
                let scale = self.read_u8()?;
                if scale > MAX_DECIMAL_SCALE {
                    return Err(BinaryError::new(format!(
                        "decimal scale {scale} exceeds maximum {MAX_DECIMAL_SCALE}"
                    )));
                }
                Ok(Value::Decimal { mantissa, scale })
            }
            VAL_STRING => Ok(Value::String(Arc::from(self.read_str()?))),
            VAL_TEXT => Ok(Value::Text(Arc::from(self.read_str()?))),
            VAL_BYTES => Ok(Value::Bytes(Arc::from(self.read_bytes()?))),
            VAL_TIMESTAMP => Ok(Value::Timestamp(self.read_i64()?)),
            VAL_DATE => Ok(Value::Date(self.read_i32()?)),
            VAL_UUID => {
                let raw = self.take(16)?;
                let bytes: [u8; 16] = raw.try_into().expect("16 bytes");
                Ok(Value::Uuid(bytes))
            }
            VAL_JSON => {
                let raw = self.read_bytes()?;
                let doc: serde_json::Value = serde_json::from_slice(raw)
                    .map_err(|error| BinaryError::new(format!("invalid JSON value: {error}")))?;
                Ok(Value::Json(doc))
            }
            VAL_VECTOR => {
                let dims = self.read_count(4)?;
                let mut vec = Vec::with_capacity(dims);
                for _ in 0..dims {
                    vec.push(self.read_f32()?);
                }
                Ok(Value::Vector(Arc::from(vec)))
            }
            VAL_GEO_POINT => Ok(Value::GeoPoint {
                lat: self.read_f64()?,
                lng: self.read_f64()?,
            }),
            VAL_ENUM => Ok(Value::Enum(self.read_u16()?)),
            VAL_ARRAY => {
                let count = self.read_count(1)?;
                let mut items = Vec::with_capacity(count);
                for _ in 0..count {
                    items.push(self.read_value(depth + 1)?);
                }
                Ok(Value::Array(Arc::from(items)))
            }
            VAL_JSON_FALLBACK => {
                let raw = self.read_bytes()?;
                serde_json::from_slice(raw).map_err(|error| {
                    BinaryError::new(format!("invalid extended value JSON: {error}"))
                })
            }
            other => Err(BinaryError::new(format!(
                "unknown binary value tag 0x{other:02x}"
            ))),
        }
    }

    fn read_parameters(&mut self) -> Result<Vec<Value>, BinaryError> {
        let count = self.read_count(1)?;
        let mut params = Vec::with_capacity(count);
        for _ in 0..count {
            params.push(self.read_value(0)?);
        }
        Ok(params)
    }

    fn read_columns(&mut self) -> Result<Vec<Column>, BinaryError> {
        let count = self.read_count(8)?;
        let mut columns = Vec::with_capacity(count);
        for _ in 0..count {
            columns.push(Column {
                name: self.read_str()?,
                data_type: self.read_str()?,
            });
        }
        Ok(columns)
    }

    fn ensure_eof(&self) -> Result<(), BinaryError> {
        if self.remaining() != 0 {
            return Err(BinaryError::new(format!(
                "trailing {} unexpected bytes at end of binary message",
                self.remaining()
            )));
        }
        Ok(())
    }
}

/// Decode one `SPD2` binary request body.
pub fn decode_request(body: &[u8]) -> Result<Request, BinaryError> {
    let mut reader = Reader::new(body);
    let opcode = reader.read_u8()?;
    let request = match opcode {
        REQ_AUTHENTICATE => Request::Authenticate {
            token: reader.read_str()?,
        },
        REQ_AUTHENTICATE_PASSWORD => Request::AuthenticatePassword {
            user: reader.read_str()?,
            password: reader.read_str()?,
        },
        REQ_AUTHENTICATE_KERBEROS => Request::AuthenticateKerberos {
            ap_req: reader.read_str()?,
        },
        REQ_START_SCRAM => Request::StartScram {
            user: reader.read_str()?,
            client_first: reader.read_str()?,
        },
        REQ_SCRAM_PROOF => Request::ScramProof {
            proof: reader.read_str()?,
            client_final: reader.read_str()?,
        },
        REQ_PING => Request::Ping,
        REQ_CANCEL => Request::Cancel {
            id: reader.read_u64()?,
        },
        REQ_CATALOG => Request::Catalog {
            id: reader.read_u64()?,
        },
        REQ_QUERY => Request::Query {
            id: reader.read_u64()?,
            sql: reader.read_str()?,
            parameters: reader.read_parameters()?,
        },
        REQ_PREPARE_STATEMENT => Request::PrepareStatement {
            id: reader.read_u64()?,
            sql: reader.read_str()?,
        },
        REQ_EXECUTE_PREPARED => Request::ExecutePrepared {
            id: reader.read_u64()?,
            statement_id: reader.read_u64()?,
            parameters: reader.read_parameters()?,
        },
        REQ_CLOSE_PREPARED => Request::ClosePrepared {
            id: reader.read_u64()?,
            statement_id: reader.read_u64()?,
        },
        REQ_USE_DATABASE => Request::UseDatabase {
            id: reader.read_u64()?,
            database: reader.read_str()?,
        },
        REQ_BEGIN_TRANSACTION => Request::BeginTransaction {
            id: reader.read_u64()?,
        },
        REQ_COMMIT_TRANSACTION => Request::CommitTransaction {
            id: reader.read_u64()?,
        },
        REQ_ROLLBACK_TRANSACTION => Request::RollbackTransaction {
            id: reader.read_u64()?,
        },
        REQ_PREPARE_2PC => Request::Prepare {
            transaction: reader.read_u64()?,
            participant: reader.read_str()?,
            intent: reader.read_str()?,
        },
        REQ_DECIDE_2PC => Request::Decide {
            transaction: reader.read_u64()?,
            record: reader.read_str()?,
        },
        REQ_APPLY_PREPARED_2PC => Request::ApplyPrepared {
            transaction: reader.read_u64()?,
        },
        REQ_DISCARD_PREPARED_2PC => Request::DiscardPrepared {
            transaction: reader.read_u64()?,
        },
        other => {
            return Err(BinaryError::new(format!(
                "unknown binary request opcode 0x{other:02x}"
            )));
        }
    };
    reader.ensure_eof()?;
    Ok(request)
}

/// Decode one `SPD2` binary response body.
pub fn decode_response(body: &[u8]) -> Result<Response, BinaryError> {
    let mut reader = Reader::new(body);
    let opcode = reader.read_u8()?;
    let response = match opcode {
        RESP_AUTHENTICATED => Response::Authenticated {
            user: reader.read_str()?,
        },
        RESP_SCRAM_CHALLENGE => Response::ScramChallenge {
            server_first: reader.read_str()?,
        },
        RESP_SCRAM_AUTHENTICATED => Response::ScramAuthenticated {
            user: reader.read_str()?,
            server_final: reader.read_str()?,
        },
        RESP_PONG => Response::Pong,
        RESP_CANCELLED => Response::Cancelled {
            id: reader.read_u64()?,
            found: reader.read_bool()?,
        },
        RESP_CATALOG => Response::Catalog {
            id: reader.read_u64()?,
            document: reader.read_str()?,
        },
        RESP_ERROR => {
            let has_id = reader.read_bool()?;
            let id = if has_id {
                Some(reader.read_u64()?)
            } else {
                None
            };
            let raw_code = reader.read_str()?;
            let code = if raw_code.is_empty() {
                None
            } else {
                Some(raw_code)
            };
            let message = reader.read_str()?;
            Response::Error { id, code, message }
        }
        RESP_RESULT => {
            let id = reader.read_u64()?;
            let affected = reader.read_u64()?;
            let message = if reader.read_bool()? {
                Some(reader.read_str()?)
            } else {
                None
            };
            let columns = reader.read_columns()?;
            let row_count = reader.read_count(4)?;
            let mut rows = Vec::with_capacity(row_count);
            for _ in 0..row_count {
                let cell_count = reader.read_count(1)?;
                let mut cells = Vec::with_capacity(cell_count);
                for _ in 0..cell_count {
                    cells.push(reader.read_value(0)?);
                }
                rows.push(cells);
            }
            Response::Result {
                id,
                columns,
                rows,
                affected,
                message,
            }
        }
        RESP_STATEMENT_PREPARED => Response::StatementPrepared {
            id: reader.read_u64()?,
            statement_id: reader.read_u64()?,
            read_only: reader.read_bool()?,
            columns: reader.read_columns()?,
        },
        RESP_STATEMENT_CLOSED => Response::StatementClosed {
            id: reader.read_u64()?,
            closed: reader.read_bool()?,
        },
        RESP_DATABASE_SELECTED => Response::DatabaseSelected {
            id: reader.read_u64()?,
            database: reader.read_str()?,
        },
        RESP_TRANSACTION_STATE => {
            let id = reader.read_u64()?;
            let state = match reader.read_u8()? {
                1 => TransactionStatus::Begun,
                2 => TransactionStatus::Committed,
                3 => TransactionStatus::RolledBack,
                other => {
                    return Err(BinaryError::new(format!(
                        "unknown transaction state byte {other}"
                    )));
                }
            };
            Response::TransactionState { id, state }
        }
        RESP_PREPARED_2PC => Response::Prepared {
            transaction: reader.read_u64()?,
        },
        RESP_DECIDED_2PC => Response::Decided {
            transaction: reader.read_u64()?,
        },
        RESP_APPLIED_2PC => Response::Applied {
            transaction: reader.read_u64()?,
        },
        other => {
            return Err(BinaryError::new(format!(
                "unknown binary response opcode 0x{other:02x}"
            )));
        }
    };
    reader.ensure_eof()?;
    Ok(response)
}
