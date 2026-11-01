//! The durable, hash-chained audit sink.
//!
//! Every record contains a canonical JSON payload, the hash of the previous
//! record, and the hash of the payload chained to that previous hash. The
//! sink is checked from the beginning when it is opened, so removing or
//! changing a record is detected before the database serves another
//! statement. A write that cannot reach the sink is refused.

use std::fs::File;
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use sha2::{Digest, Sha256};
use sonic_core::{SonicError, SonicResult};

use crate::security::Session;

const ZERO_HASH: &str = "0000000000000000000000000000000000000000000000000000000000000000";

/// The append-only audit sink.
pub(crate) struct AuditLog {
    file: File,
    path: PathBuf,
    previous: String,
    sequence: u64,
}

impl AuditLog {
    /// Open the sink below `directory`, verifying the existing chain.
    pub(crate) fn open(directory: &Path) -> SonicResult<AuditLog> {
        sonic_storage::security::create_private_directory(directory)?;
        let path = directory.join("audit.log");
        let mut file = sonic_storage::security::open_private_file(&path).map_err(|error| {
            SonicError::Internal(format!("the audit sink cannot be opened: {error}"))
        })?;
        sonic_storage::security::ensure_private_file(&path)?;

        let (previous, sequence) = verify(&path)?;
        file.seek(SeekFrom::End(0)).map_err(|error| {
            SonicError::Internal(format!("the audit sink cannot be positioned: {error}"))
        })?;
        Ok(AuditLog {
            file,
            path,
            previous,
            sequence,
        })
    }

    /// Append one record and make it durable before returning.
    pub(crate) fn append(
        &mut self,
        session: &Session,
        action: &str,
        target: &str,
        outcome: &str,
    ) -> SonicResult<()> {
        self.sequence += 1;
        let payload = serde_json::json!({
            "seq": self.sequence,
            "time": crate::database::now_micros(),
            "user": session.user(),
            "user_id": session.user_id(),
            "roles": session.roles(),
            "tenant": session.tenant(),
            "action": action,
            "target": target,
            "outcome": outcome,
        })
        .to_string();
        let hash = chain_hash(&self.previous, &payload);
        let line = serde_json::json!({
            "payload": payload,
            "prev": self.previous,
            "hash": hash,
        })
        .to_string();
        writeln!(self.file, "{line}").map_err(|error| {
            SonicError::Internal(format!(
                "the audit sink at {} cannot be written: {error}",
                self.path.display()
            ))
        })?;
        self.file.sync_data().map_err(|error| {
            SonicError::Internal(format!(
                "the audit sink at {} cannot be made durable: {error}",
                self.path.display()
            ))
        })?;
        self.previous = hash;
        Ok(())
    }
}

fn verify(path: &Path) -> SonicResult<(String, u64)> {
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok((ZERO_HASH.to_owned(), 0));
        }
        Err(error) => {
            return Err(SonicError::Internal(format!(
                "the audit sink cannot be read: {error}"
            )));
        }
    };
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)
        .map_err(|error| SonicError::Internal(format!("the audit sink cannot be read: {error}")))?;
    let mut previous = ZERO_HASH.to_owned();
    let mut sequence = 0u64;
    for line in BufReader::new(bytes.as_slice()).lines() {
        let line = line.map_err(|error| {
            SonicError::Internal(format!(
                "the audit sink contains an unreadable line: {error}"
            ))
        })?;
        if line.trim().is_empty() {
            continue;
        }
        let value: serde_json::Value = serde_json::from_str(&line).map_err(|error| {
            SonicError::Corruption(format!("the audit sink contains invalid JSON: {error}"))
        })?;
        let payload = value
            .get("payload")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| SonicError::Corruption("the audit record has no payload".to_owned()))?;
        let stored_previous = value
            .get("prev")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| {
                SonicError::Corruption("the audit record has no previous hash".to_owned())
            })?;
        let stored_hash = value
            .get("hash")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| SonicError::Corruption("the audit record has no hash".to_owned()))?;
        if stored_previous != previous {
            return Err(SonicError::Corruption(
                "the audit hash chain is broken".to_owned(),
            ));
        }
        if chain_hash(stored_previous, payload) != stored_hash {
            return Err(SonicError::Corruption(
                "the audit record does not match its hash".to_owned(),
            ));
        }
        let record: serde_json::Value = serde_json::from_str(payload).map_err(|error| {
            SonicError::Corruption(format!("the audit payload is invalid: {error}"))
        })?;
        sequence = record
            .get("seq")
            .and_then(serde_json::Value::as_u64)
            .ok_or_else(|| SonicError::Corruption("the audit record has no sequence".to_owned()))?;
        previous = stored_hash.to_owned();
    }
    Ok((previous, sequence))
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

    #[test]
    fn a_tampered_record_is_refused() {
        let directory = tempfile::TempDir::new().unwrap();
        let mut log = AuditLog::open(directory.path()).unwrap();
        let session = Session::new("alice", ["reader"]);
        log.append(&session, "select", "docs", "ok").unwrap();
        log.append(&session, "update", "docs", "ok").unwrap();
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
            let mut log = AuditLog::open(directory.path()).unwrap();
            log.append(&session, "select", "docs", "ok").unwrap();
        }
        let mut log = AuditLog::open(directory.path()).unwrap();
        log.append(&session, "select", "docs", "ok").unwrap();
        assert_eq!(log.sequence, 2);
    }
}
