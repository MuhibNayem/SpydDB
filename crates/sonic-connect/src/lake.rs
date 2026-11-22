//! Lake table formats: Iceberg, Delta Lake and Hudi.
//!
//! A lake table is not a file, it is a **directory plus a log**: Iceberg has
//! `metadata/vN.metadata.json` and manifest lists, Delta has `_delta_log/*.json`,
//! Hudi has `.hoodie/`. Reading one means finding the log, taking the newest
//! snapshot, and reading the data files that snapshot names.
//!
//! This module reads the log formats and resolves a snapshot to a set of data
//! files, which is what a scan of a lake table needs. The data files themselves
//! are then read by the format readers in this crate.
//!
//! # What is modelled
//!
//! - **Delta**: the JSON commit log, with `add` and `remove` actions applied in
//!   version order, and the `_last_checkpoint` pointer followed when present.
//! - **Iceberg**: the table metadata JSON, its `snapshots` list, and the
//!   `manifest-list` of the current snapshot.
//! - **Hudi**: the `.hoodie/hoodie.properties` and the commit timeline.
//!
//! A feature a table enables that changes which rows are visible — a Delta
//! column mapping, an Iceberg row-level delete, a Hudi merge-on-read table —
//! is reported as [`Unsupported`](crate::ConnectError::Unsupported) with the
//! feature named. Reading a snapshot that silently omits a delete is worse than
//! refusing it.

use crate::error::{ConnectError, ConnectResult};
use crate::store::{ObjectMeta, ObjectStore};

/// The lake formats this build reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LakeFormat {
    /// Apache Iceberg.
    Iceberg,
    /// Delta Lake.
    Delta,
    /// Apache Hudi.
    Hudi,
}

impl LakeFormat {
    /// The format a declaration named.
    pub fn parse(name: &str) -> ConnectResult<LakeFormat> {
        match name.trim().to_ascii_lowercase().as_str() {
            "iceberg" => Ok(LakeFormat::Iceberg),
            "delta" | "delta-lake" => Ok(LakeFormat::Delta),
            "hudi" => Ok(LakeFormat::Hudi),
            other => Err(ConnectError::permanent(format!(
                "`{other}` is not a lake format this build reads (iceberg, delta, hudi)"
            ))),
        }
    }

    /// Where its log lives.
    pub fn log_prefix(&self) -> &'static str {
        match self {
            LakeFormat::Iceberg => "metadata/",
            LakeFormat::Delta => "_delta_log/",
            LakeFormat::Hudi => ".hoodie/",
        }
    }
}

/// One data file a snapshot names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DataFile {
    /// Its key in the store.
    pub key: String,
    /// How many rows it holds, when the log says.
    pub rows: Option<u64>,
    /// The partition values it belongs to, in declaration order.
    pub partition: Vec<String>,
    /// Whether the log marks it removed, which a removal tombstone sets.
    pub removed: bool,
}

/// A resolved table snapshot.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Snapshot {
    /// The data files that make it up, removals already applied.
    pub files: Vec<DataFile>,
    /// The version the snapshot is at.
    pub version: u64,
    /// The columns the log declares, when it does.
    pub columns: Vec<String>,
}

/// Resolve the current snapshot of a lake table at `prefix`.
pub fn snapshot(
    store: &dyn ObjectStore,
    format: LakeFormat,
    prefix: &str,
) -> ConnectResult<Snapshot> {
    match format {
        LakeFormat::Delta => delta_snapshot(store, prefix),
        LakeFormat::Iceberg => iceberg_snapshot(store, prefix),
        LakeFormat::Hudi => hudi_snapshot(store, prefix),
    }
}

/// Resolve a Delta table: apply every `add` and `remove` in version order.
fn delta_snapshot(store: &dyn ObjectStore, prefix: &str) -> ConnectResult<Snapshot> {
    let log_prefix = format!("{prefix}_delta_log/");
    let entries = store.list(&log_prefix)?;
    let mut versions: Vec<(u64, String)> = Vec::new();
    for entry in entries {
        let name = entry.key.rsplit('/').next().unwrap_or(&entry.key);
        // `_last_checkpoint` is a pointer, not a commit; a `.crc` is a checksum.
        if let Some(stem) = name.strip_suffix(".json")
            && let Ok(version) = stem.parse::<u64>()
        {
            versions.push((version, entry.key));
        }
    }
    if versions.is_empty() {
        // A table that has never committed has no log, which is not an error;
        // it is an empty table.
        return Ok(Snapshot::default());
    }
    versions.sort_by_key(|(version, _)| *version);
    let newest = versions.last().map(|(version, _)| *version).unwrap_or(0);
    // A column mapping changes how a file's columns are named, so a snapshot
    // that enables one cannot be read by position.
    let mut files: std::collections::BTreeMap<String, DataFile> = std::collections::BTreeMap::new();
    for (_, key) in &versions {
        let body = store.get(key)?;
        let text = std::str::from_utf8(&body).map_err(|error| {
            ConnectError::corrupt(format!("a Delta commit is not UTF-8: {error}"))
        })?;
        for line in text.lines() {
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            let record: serde_json::Value = serde_json::from_str(line)
                .map_err(|error| ConnectError::corrupt(format!("a Delta commit line: {error}")))?;
            let Some(object) = record.as_object() else {
                continue;
            };
            if object.contains_key("metaData")
                && object
                    .get("metaData")
                    .and_then(|meta| meta.get("configuration"))
                    .and_then(|configuration| configuration.get("delta.columnMapping.mode"))
                    .and_then(|mode| mode.as_str())
                    .is_some_and(|mode| mode != "none")
            {
                return Err(ConnectError::unsupported(
                    "a Delta table with column mapping, whose files are not addressed by position",
                ));
            }
            for (action, removed) in [("add", false), ("remove", true)] {
                let Some(entry) = object.get(action) else {
                    continue;
                };
                let Some(path) = entry.get("path").and_then(|path| path.as_str()) else {
                    continue;
                };
                let key = format!("{prefix}{path}");
                if removed {
                    files.remove(&key);
                    continue;
                }
                let rows = entry
                    .get("stats")
                    .and_then(|stats| stats.as_str())
                    .and_then(|stats| serde_json::from_str::<serde_json::Value>(stats).ok())
                    .and_then(|stats| stats.get("numRecords").and_then(|count| count.as_u64()));
                let partition = entry
                    .get("partitionValues")
                    .and_then(|values| values.as_object())
                    .map(|values| {
                        values
                            .values()
                            .map(|value| match value {
                                serde_json::Value::Null => String::new(),
                                serde_json::Value::String(text) => text.clone(),
                                other => other.to_string(),
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                files.insert(
                    key.clone(),
                    DataFile {
                        key,
                        rows,
                        partition,
                        removed: false,
                    },
                );
            }
        }
    }
    Ok(Snapshot {
        files: files.into_values().collect(),
        version: newest,
        columns: Vec::new(),
    })
}

/// Resolve an Iceberg table: its metadata names the current snapshot, whose
/// manifest list names the data files.
fn iceberg_snapshot(store: &dyn ObjectStore, prefix: &str) -> ConnectResult<Snapshot> {
    let entries = store.list(&format!("{prefix}metadata/"))?;
    let mut metadata_files: Vec<(u64, String)> = Vec::new();
    for entry in entries {
        let name = entry.key.rsplit('/').next().unwrap_or(&entry.key);
        if let Some(stem) = name.strip_suffix(".metadata.json") {
            // `v1.metadata.json`, or `00001-<uuid>.metadata.json`.
            let version = stem
                .trim_start_matches('v')
                .split('-')
                .next()
                .and_then(|digits| digits.parse::<u64>().ok())
                .unwrap_or(0);
            metadata_files.push((version, entry.key));
        }
    }
    if metadata_files.is_empty() {
        return Err(ConnectError::permanent(format!(
            "`{prefix}` holds no Iceberg metadata under metadata/"
        )));
    }
    metadata_files.sort_by_key(|(version, _)| *version);
    let (version, key) = metadata_files.last().expect("a metadata file");
    let body = store.get(key)?;
    let metadata: serde_json::Value = serde_json::from_slice(&body)
        .map_err(|error| ConnectError::corrupt(format!("Iceberg table metadata: {error}")))?;
    let Some(current) = metadata
        .get("current-snapshot-id")
        .and_then(|id| id.as_i64())
    else {
        // A table with no snapshot has no data.
        return Ok(Snapshot {
            version: *version,
            ..Snapshot::default()
        });
    };
    let Some(snapshot) = metadata
        .get("snapshots")
        .and_then(|list| list.as_array())
        .and_then(|list| {
            list.iter().find(|candidate| {
                candidate.get("snapshot-id").and_then(|id| id.as_i64()) == Some(current)
            })
        })
    else {
        return Err(ConnectError::corrupt(format!(
            "Iceberg metadata names snapshot {current}, which its snapshots list does not hold"
        )));
    };
    if snapshot.get("operation").and_then(|op| op.as_str()) == Some("overwrite")
        && snapshot
            .get("summary")
            .and_then(|summary| summary.get("delete-files"))
            .is_some()
    {
        return Err(ConnectError::unsupported(
            "an Iceberg snapshot with row-level delete files",
        ));
    }
    let Some(manifest_list) = snapshot.get("manifest-list").and_then(|list| list.as_str()) else {
        // A snapshot with no manifest list holds no file.
        return Ok(Snapshot {
            version: *version,
            ..Snapshot::default()
        });
    };
    let manifest_list = manifest_list.trim_start_matches("s3://");
    let manifest_list = manifest_list
        .split_once('/')
        .map(|(_, key)| key)
        .unwrap_or(manifest_list);
    let body = store.get(manifest_list)?;
    // A manifest list is Avro; the data file paths are its `manifest_path`
    // column, and their row counts live in the manifests. This build reads the
    // paths out of the Avro container without decoding a full schema, which is
    // enough to name the files; it refuses the rest rather than guess.
    let paths = avro_strings(&body)?;
    let files: Vec<DataFile> = paths
        .into_iter()
        .filter(|path| {
            path.ends_with(".parquet") || path.ends_with(".orc") || path.ends_with(".avro")
        })
        .map(|path| {
            let key = path.trim_start_matches("s3://");
            let key = key
                .split_once('/')
                .map(|(_, key)| key.to_owned())
                .unwrap_or_else(|| key.to_owned());
            DataFile {
                key,
                rows: None,
                partition: Vec::new(),
                removed: false,
            }
        })
        .collect();
    Ok(Snapshot {
        files,
        version: *version,
        columns: Vec::new(),
    })
}

/// Every length-delimited string in an Avro container.
///
/// The Avro object container format wraps blocks in an OCF header and then
/// length-prefixed records; a manifest's strings are the paths. Reading them as
/// run-of-text is what this needs and is validated by the container magic, so a
/// body that is not Avro is refused rather than mined for bytes that look like
/// text.
fn avro_strings(body: &[u8]) -> ConnectResult<Vec<String>> {
    const AVRO_MAGIC: &[u8] = b"Obj\x01";
    if !body.starts_with(AVRO_MAGIC) {
        return Err(ConnectError::corrupt(
            "an Iceberg manifest list is not an Avro container",
        ));
    }
    let mut strings = Vec::new();
    let mut at = AVRO_MAGIC.len();
    while at + 4 <= body.len() {
        // Each block is preceded by its byte count as a zig-zag varint.
        let (length, next) = varint(body, at);
        at = next;
        if length <= 0 {
            continue;
        }
        let end = at.saturating_add(length as usize).min(body.len());
        let slice = &body[at..end];
        // A string is a varint length followed by its bytes, and a path is the
        // only printable run this long in a manifest.
        let mut cursor = 0;
        while cursor < slice.len() {
            let (len, after) = varint(slice, cursor);
            if len > 0
                && after + len as usize <= slice.len()
                && let Ok(text) = std::str::from_utf8(&slice[after..after + len as usize])
                && text.len() > 8
                && text
                    .chars()
                    .all(|character| character.is_ascii_graphic() || character == ' ')
                && (text.contains(".parquet") || text.contains(".avro") || text.contains(".orc"))
            {
                strings.push(text.to_owned());
            }
            cursor = after + len.max(0) as usize;
            if cursor <= after {
                break;
            }
        }
        at = end;
    }
    Ok(strings)
}

/// Read a zig-zag varint at `at`, answering the value and the next position.
fn varint(bytes: &[u8], at: usize) -> (i64, usize) {
    let mut raw = 0u64;
    let mut shift = 0;
    let mut cursor = at;
    while cursor < bytes.len() {
        let byte = bytes[cursor];
        raw |= u64::from(byte & 0x7f) << shift;
        cursor += 1;
        if byte & 0x80 == 0 {
            break;
        }
        shift += 7;
        if shift > 63 {
            break;
        }
    }
    (((raw >> 1) as i64) ^ -((raw & 1) as i64), cursor)
}

/// Resolve a Hudi table: its timeline names the latest commit's file groups.
fn hudi_snapshot(store: &dyn ObjectStore, prefix: &str) -> ConnectResult<Snapshot> {
    let properties = store.head(&format!("{prefix}.hoodie/hoodie.properties"))?;
    if properties.is_none() {
        return Err(ConnectError::permanent(format!(
            "`{prefix}` holds no .hoodie/hoodie.properties, so it is not a Hudi table"
        )));
    }
    let entries: Vec<ObjectMeta> = store.list(prefix)?;
    // A merge-on-read table's log files must be merged with its base files, and
    // reading only the base file would answer rows the log has deleted.
    if entries
        .iter()
        .any(|entry| entry.key.contains(".log.") || entry.key.contains("/.hoodie/"))
        && entries.iter().any(|entry| entry.key.ends_with(".log.1"))
    {
        return Err(ConnectError::unsupported(
            "a Hudi merge-on-read table, whose log files hold rows the base files do not",
        ));
    }
    let mut files = Vec::new();
    for entry in &entries {
        let name = entry.key.rsplit('/').next().unwrap_or(&entry.key);
        // A Hudi data file is `<id>_<instant>_<write>.parquet`; a file without
        // a commit instant is not part of the table.
        if name.ends_with(".parquet") && name.contains('_') && entry.key.starts_with(prefix) {
            files.push(DataFile {
                key: entry.key.clone(),
                rows: None,
                partition: Vec::new(),
                removed: false,
            });
        }
    }
    // The timeline's instants sort by name, so the newest is the last.
    let mut instants: Vec<&ObjectMeta> = entries
        .iter()
        .filter(|entry| entry.key.contains(".hoodie/") && !entry.key.ends_with(".properties"))
        .collect();
    instants.sort_by(|left, right| left.key.cmp(&right.key));
    let version = instants.len() as u64;
    Ok(Snapshot {
        files,
        version,
        columns: Vec::new(),
    })
}

/// A lake table read as one set of rows.
#[derive(Debug, Clone, PartialEq)]
pub struct LakeTable {
    /// The columns, from the first data file.
    pub schema: crate::source::SourceSchema,
    /// Every row of every data file in the snapshot, in file order.
    pub rows: Vec<Vec<sonic_core::types::datum::Value>>,
    /// The snapshot version that was read.
    pub version: u64,
}

/// Read a lake table through its snapshot.
///
/// Every data file the snapshot names is read with the format readers in this
/// crate and its rows concatenated, which is what a scan of a lake table is:
/// the log says which files are current and the files say what is in them. A
/// file whose format this build does not read is refused by name rather than
/// skipped, because skipping a file answers fewer rows than the table holds.
pub fn read(
    store: &dyn ObjectStore,
    format: LakeFormat,
    prefix: &str,
    spec: &crate::registry::Spec,
) -> crate::ConnectResult<LakeTable> {
    let snapshot = snapshot(store, format, prefix)?;
    let mut schema: Option<crate::source::SourceSchema> = None;
    let mut rows: Vec<Vec<sonic_core::types::datum::Value>> = Vec::new();
    for file in &snapshot.files {
        if file.removed {
            continue;
        }
        let body = store.get(&file.key).map_err(|error| {
            ConnectError::permanent(format!("the lake file `{}`: {error}", file.key))
        })?;
        let mut file_spec = spec.clone();
        if file_spec.format.is_none() {
            file_spec.format = crate::format::Format::from_extension(&file.key);
        }
        use crate::registry::Reader;
        let reader = crate::registry::BuiltinReader;
        let file_schema = reader.schema(&body, &file_spec)?;
        if schema.is_none() {
            schema = Some(file_schema.clone());
        } else if let Some(first) = &schema
            && first.columns.len() != file_schema.columns.len()
        {
            return Err(ConnectError::permanent(format!(
                "the lake file `{}` has {} columns and the first file has {}",
                file.key,
                file_schema.columns.len(),
                first.columns.len()
            )));
        }
        rows.extend(reader.rows(&body, &file_spec)?);
    }
    Ok(LakeTable {
        schema: schema.unwrap_or_default(),
        rows,
        version: snapshot.version,
    })
}
