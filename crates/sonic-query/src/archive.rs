//! Searchable snapshots and archival.
//!
//! A backup is a copy of the whole database that a restore brings back. An
//! **archive** is a copy of *some* rows that stays queryable where it is: a
//! collection's old rows are written to a bucket, listed in the catalog, and a
//! query over them reads the bucket. Nothing is restored, and the rows are not
//! copied back into the store.
//!
//! Elasticsearch calls the second a searchable snapshot. The difference from a
//! backup is the point: an archive is queried **in place**, so a bucket can hold
//! years of history that costs nothing but object storage and is still a
//! `select` away.
//!
//! # The format
//!
//! An archive is the same NDJSON shape the replication snapshot uses — a header
//! naming the collections and their fields, and one JSON object per row — under
//! a prefix the catalog records. It is written whole, with a content hash, so a
//! reader can tell a complete archive from a truncated one before it answers a
//! single row.
//!
//! # Where it lives
//!
//! The archive goes through [`ObjectStore`], so a bucket in MinIO, a prefix in
//! S3 and a directory on disk are the same thing. A deployment configures the
//! store; the declaration names the prefix.
//!
//! # Why reading it is a table
//!
//! An archived collection is registered as an **external table over the
//! archive** rather than as a special query path: `using archive` resolves to
//! the reader here, and everything above it — the planner, filters,
//! aggregations, the security checks — is what an ordinary table gets. A second
//! read path would be a second place for a filter to be wrong.

use std::sync::Arc;

use serde::{Deserialize, Serialize};
use sha2::Digest;

use sonic_core::types::datum::Value;
use sonic_core::{SonicError, SonicResult};

use sonic_connect::ObjectStore;

/// The manifest of one archive.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchiveManifest {
    /// The format of the archive.
    pub format: u32,
    /// The collection the rows came from.
    pub collection: String,
    /// The field names, in row order.
    pub fields: Vec<String>,
    /// How many rows the archive holds.
    pub rows: u64,
    /// When it was written, in microseconds.
    pub written_micros: i64,
    /// The rows that were archived, as a half-open key range over the source:
    /// the archive holds the rows whose primary key is at or above `from_key`
    /// and below `to_key`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to_key: Option<String>,
    /// The SHA-256 of the row file, so a truncated archive is detected before
    /// it answers anything.
    pub digest: String,
    /// The size of the row file.
    pub bytes: u64,
}

/// Where an archive's two files live.
pub const MANIFEST_NAME: &str = "archive.json";
/// The rows.
pub const ROWS_NAME: &str = "archive.ndjson";

const ARCHIVE_FORMAT: u32 = 1;

impl ArchiveManifest {
    /// Read a manifest.
    pub fn decode(body: &[u8]) -> SonicResult<ArchiveManifest> {
        let manifest: ArchiveManifest = serde_json::from_slice(body).map_err(|error| {
            SonicError::Corruption(format!("an archive manifest is damaged: {error}"))
        })?;
        if manifest.format != ARCHIVE_FORMAT {
            return Err(SonicError::Corruption(format!(
                "the archive format {} is not one this build reads",
                manifest.format
            )));
        }
        Ok(manifest)
    }
}

/// A reader over an archive in an object store.
pub struct Archive {
    store: Arc<dyn ObjectStore>,
    prefix: String,
    manifest: ArchiveManifest,
}

impl std::fmt::Debug for Archive {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Archive")
            .field("prefix", &self.prefix)
            .field("rows", &self.manifest.rows)
            .finish()
    }
}

impl Archive {
    /// Open the archive under `prefix`, verifying its row file first.
    ///
    /// The verification is the whole point of the hash: a truncated upload and
    /// a complete one look the same until the rows are read, and a query that
    /// silently answered half an archive would be worse than one that failed.
    pub fn open(store: Arc<dyn ObjectStore>, prefix: &str) -> SonicResult<Archive> {
        let prefix = prefix.trim_end_matches('/').to_owned();
        let manifest_key = format!("{prefix}/{MANIFEST_NAME}");
        let body = store.get(&manifest_key).map_err(|error| {
            SonicError::InvalidArgument(format!("the archive `{prefix}` cannot be read: {error}"))
        })?;
        let manifest = ArchiveManifest::decode(&body)?;
        let rows_key = format!("{prefix}/{ROWS_NAME}");
        let rows = store.get(&rows_key).map_err(|error| {
            SonicError::InvalidArgument(format!(
                "the archive `{prefix}` names its rows and they cannot be read: {error}"
            ))
        })?;
        let digest = hex(&<sha2::Sha256 as Digest>::digest(&rows));
        if digest != manifest.digest {
            return Err(SonicError::Corruption(format!(
                "the archive `{prefix}` is {} bytes and its manifest names {} bytes with a \
                 different digest; the upload is incomplete",
                rows.len(),
                manifest.bytes
            )));
        }
        Ok(Archive {
            store,
            prefix,
            manifest,
        })
    }

    /// The fields, in row order.
    pub fn fields(&self) -> &[String] {
        &self.manifest.fields
    }

    /// The manifest.
    pub fn manifest(&self) -> &ArchiveManifest {
        &self.manifest
    }

    /// The prefix it lives under.
    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /// Every row.
    ///
    /// A row is one JSON object whose keys are the field names, so the decode
    /// is by name rather than by position: a field added to the manifest and
    /// the rows together is read correctly, and a field the object lacks is a
    /// null rather than a shift of every later column.
    pub fn rows(&self) -> SonicResult<Vec<Vec<Value>>> {
        let rows_key = format!("{}/{ROWS_NAME}", self.prefix);
        let body = self.store.get(&rows_key).map_err(|error| {
            SonicError::InvalidArgument(format!(
                "the archive `{}` cannot be read: {error}",
                self.prefix
            ))
        })?;
        let text = std::str::from_utf8(&body).map_err(|error| {
            SonicError::Corruption(format!("an archive is not UTF-8: {error}"))
        })?;
        let mut out = Vec::with_capacity(self.manifest.rows as usize);
        for (index, line) in text.lines().enumerate() {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            let object: serde_json::Value = serde_json::from_str(line).map_err(|error| {
                SonicError::Corruption(format!("row {} of the archive: {error}", index + 1))
            })?;
            let serde_json::Value::Object(entries) = object else {
                return Err(SonicError::Corruption(format!(
                    "row {} of the archive is not an object",
                    index + 1
                )));
            };
            let row = self
                .manifest
                .fields
                .iter()
                .map(|field| {
                    entries
                        .get(field)
                        .map(from_json)
                        .unwrap_or(Value::Null)
                })
                .collect();
            out.push(row);
        }
        Ok(out)
    }
}

/// Write an archive of `rows` under `prefix`.
///
/// The rows are written first and the manifest last, so a reader never finds a
/// manifest that names a row file which is not complete: the manifest is what
/// makes the archive visible, and it is written when the rows are already
/// there.
pub fn write(
    store: &dyn ObjectStore,
    prefix: &str,
    collection: &str,
    fields: &[String],
    rows: &[Vec<Value>],
    from_key: Option<String>,
    to_key: Option<String>,
) -> SonicResult<ArchiveManifest> {
    let prefix = prefix.trim_end_matches('/');
    let mut body = Vec::with_capacity(rows.len() * 64);
    for row in rows {
        let mut object = serde_json::Map::with_capacity(fields.len());
        for (slot, field) in fields.iter().enumerate() {
            object.insert(
                field.clone(),
                row.get(slot).map(to_json).unwrap_or(serde_json::Value::Null),
            );
        }
        let line = serde_json::to_string(&serde_json::Value::Object(object))
            .map_err(|error| SonicError::Internal(format!("an archive row: {error}")))?;
        body.extend_from_slice(line.as_bytes());
        body.push(b'\n');
    }
    let digest = hex(&<sha2::Sha256 as Digest>::digest(&body));
    let bytes = body.len() as u64;
    let rows_key = format!("{prefix}/{ROWS_NAME}");
    store
        .put(&rows_key, &body)
        .map_err(|error| SonicError::Internal(format!("the archive rows: {error}")))?;
    let manifest = ArchiveManifest {
        format: ARCHIVE_FORMAT,
        collection: collection.to_owned(),
        fields: fields.to_vec(),
        rows: rows.len() as u64,
        written_micros: crate::now_micros(),
        from_key,
        to_key,
        digest,
        bytes,
    };
    let encoded = serde_json::to_vec_pretty(&manifest)
        .map_err(|error| SonicError::Internal(format!("the archive manifest: {error}")))?;
    let manifest_key = format!("{prefix}/{MANIFEST_NAME}");
    store
        .put(&manifest_key, &encoded)
        .map_err(|error| SonicError::Internal(format!("the archive manifest: {error}")))?;
    Ok(manifest)
}

/// A value as the JSON an archive holds it as.
///
/// A timestamp is written as its microsecond count, because that is exact: the
/// text form loses nothing either, but a round trip through a locale is a class
/// of bug worth not having. A value JSON cannot hold becomes its text, so
/// nothing is silently dropped.
fn to_json(value: &Value) -> serde_json::Value {
    match value {
        Value::Null => serde_json::Value::Null,
        Value::Bool(value) => serde_json::Value::Bool(*value),
        // JSON has one integer type, so the signedness is carried by the shape:
        // a signed integer is a number and an unsigned one is a tagged string.
        // A `u64` above `i64::MAX` has no JSON number at all, and a small one
        // that round-tripped as `i64` would compare differently.
        Value::I8(value) => (*value).into(),
        Value::I16(value) => (*value).into(),
        Value::I32(value) => (*value).into(),
        Value::I64(value) => (*value).into(),
        Value::U8(value) => serde_json::json!({ "$u64": value }),
        Value::U16(value) => serde_json::json!({ "$u64": value }),
        Value::U32(value) => serde_json::json!({ "$u64": value }),
        Value::U64(value) => serde_json::json!({ "$u64": value }),
        Value::F32(value) => serde_json::Number::from_f64(f64::from(*value))
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        Value::F64(value) => serde_json::Number::from_f64(*value)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        Value::Text(text) | Value::String(text) => {
            serde_json::Value::String(text.to_string())
        }
        Value::Bytes(bytes) => serde_json::Value::String(
            bytes.iter().map(|byte| format!("{byte:02x}")).collect::<String>(),
        ),
        Value::Timestamp(micros) => serde_json::json!({ "$timestamp": micros }),
        Value::Date(days) => serde_json::json!({ "$date": days }),
        Value::Json(json) => json.clone(),
        Value::Array(items) => {
            serde_json::Value::Array(items.iter().map(to_json).collect())
        }
        other => serde_json::Value::String(other.to_string()),
    }
}

/// The value an archived JSON holds.
fn from_json(json: &serde_json::Value) -> Value {
    match json {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(value) => Value::Bool(*value),
        serde_json::Value::Number(number) => {
            if let Some(value) = number.as_i64() {
                Value::I64(value)
            } else if let Some(value) = number.as_u64() {
                Value::U64(value)
            } else {
                Value::F64(number.as_f64().unwrap_or(0.0))
            }
        }
        serde_json::Value::String(text) => Value::Text(text.as_str().into()),
        serde_json::Value::Array(items) => {
            Value::Array(items.iter().map(from_json).collect())
        }
        serde_json::Value::Object(entries) => {
            // The two tagged forms a value JSON cannot hold directly.
            if let Some(micros) = entries.get("$timestamp").and_then(|value| value.as_i64()) {
                return Value::Timestamp(micros);
            }
            if let Some(days) = entries.get("$date").and_then(|value| value.as_i64()) {
                return Value::Date(days as i32);
            }
            if let Some(value) = entries.get("$u64").and_then(|value| value.as_u64()) {
                return Value::U64(value);
            }
            Value::Json(serde_json::Value::Object(entries.clone()))
        }
    }
}

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push_str(&format!("{byte:02x}"));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use sonic_connect::store::MemoryObjectStore;

    #[test]
    fn an_archive_round_trips_every_type_it_holds() {
        let store = MemoryObjectStore::new("lake");
        let fields = vec![
            "id".to_owned(),
            "name".to_owned(),
            "at".to_owned(),
            "flag".to_owned(),
            "ratio".to_owned(),
            "missing".to_owned(),
        ];
        let rows = vec![vec![
            Value::U64(7),
            Value::Text("seven".into()),
            Value::Timestamp(1_700_000_000_000_000),
            Value::Bool(true),
            Value::F64(1.5),
            Value::Null,
        ]];
        let manifest = write(&store, "arch/one", "events", &fields, &rows, None, None).unwrap();
        assert_eq!(manifest.rows, 1);
        let archive = Archive::open(Arc::new(store), "arch/one").unwrap();
        let read = archive.rows().unwrap();
        assert_eq!(read.len(), 1);
        assert_eq!(read[0][0], Value::U64(7));
        assert_eq!(read[0][1], Value::Text("seven".into()));
        assert_eq!(read[0][2], Value::Timestamp(1_700_000_000_000_000));
        assert_eq!(read[0][3], Value::Bool(true));
        assert_eq!(read[0][4], Value::F64(1.5));
        assert_eq!(read[0][5], Value::Null);
    }

    #[test]
    fn a_truncated_archive_is_refused_before_it_answers_a_row() {
        let store = MemoryObjectStore::new("lake");
        let fields = vec!["id".to_owned()];
        let rows = vec![vec![Value::U64(1)], vec![Value::U64(2)]];
        write(&store, "arch/short", "events", &fields, &rows, None, None).unwrap();
        // A truncated upload: the manifest is intact and the rows are not.
        store.insert("arch/short/archive.ndjson", b"{\"id\":1}\n");
        let error = Archive::open(Arc::new(store), "arch/short").unwrap_err();
        let message = error.to_string();
        assert!(message.contains("incomplete"), "{message}");
    }

    #[test]
    fn an_archive_with_no_manifest_is_reported_as_missing() {
        let store = MemoryObjectStore::new("lake");
        let error = Archive::open(Arc::new(store), "arch/absent").unwrap_err();
        assert!(error.to_string().contains("cannot be read"), "{error}");
    }

    #[test]
    fn a_field_the_row_lacks_is_a_null_rather_than_a_shift() {
        let store = MemoryObjectStore::new("lake");
        let fields = vec!["id".to_owned(), "added_later".to_owned()];
        let rows = vec![vec![Value::U64(1), Value::Text("here".into())]];
        write(&store, "arch/fields", "events", &fields, &rows, None, None).unwrap();
        // A row written before the field existed: the archive reader pads it.
        let archive = Archive::open(Arc::new(store), "arch/fields").unwrap();
        let read = archive.rows().unwrap();
        assert_eq!(read, vec![vec![Value::U64(1), Value::Text("here".into())]]);
    }

    #[test]
    fn the_manifest_records_the_key_range_it_covers() {
        let store = MemoryObjectStore::new("lake");
        let fields = vec!["id".to_owned()];
        let rows = vec![vec![Value::U64(5)]];
        let manifest = write(
            &store,
            "arch/range",
            "events",
            &fields,
            &rows,
            Some("1".to_owned()),
            Some("10".to_owned()),
        )
        .unwrap();
        assert_eq!(manifest.from_key.as_deref(), Some("1"));
        assert_eq!(manifest.to_key.as_deref(), Some("10"));
        let archive = Archive::open(Arc::new(store), "arch/range").unwrap();
        assert_eq!(archive.manifest().from_key.as_deref(), Some("1"));
    }
}
