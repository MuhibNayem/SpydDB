//! Object storage: buckets, keys, listing, and the lake formats on top.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::error::{ConnectError, ConnectResult};

/// What a listing says about one object.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectMeta {
    /// The key inside the bucket.
    pub key: String,
    /// How long it is.
    pub len: u64,
    /// When it was last written, in Unix milliseconds.
    pub modified_ms: Option<i64>,
    /// Its entity tag, which a conditional read compares.
    pub etag: Option<String>,
}

/// A bucket of objects.
///
/// An object store is a flat keyspace, so a "directory" is a prefix: `list`
/// answers every key starting with one, which is what a partitioned lake table
/// needs.
pub trait ObjectStore: Send + Sync {
    /// The whole object.
    fn get(&self, key: &str) -> ConnectResult<Vec<u8>>;

    /// A byte range of an object.
    ///
    /// A Parquet reader uses this to read a footer without fetching a whole
    /// file, which is the difference between planning a lake query and copying
    /// the lake.
    fn get_range(&self, key: &str, start: u64, len: u64) -> ConnectResult<Vec<u8>>;

    /// Every object under a prefix.
    fn list(&self, prefix: &str) -> ConnectResult<Vec<ObjectMeta>>;

    /// The object's metadata, or `None` when it does not exist.
    fn head(&self, key: &str) -> ConnectResult<Option<ObjectMeta>>;

    /// Put an object, answering its etag.
    fn put(&self, key: &str, body: &[u8]) -> ConnectResult<String> {
        let _ = (key, body);
        Err(ConnectError::unsupported("write to this object store"))
    }

    /// The bucket's name, for logs.
    fn bucket(&self) -> &str;
}

/// An object store held in memory.
///
/// This is what the tests run against. It models the two things an object store
/// does that a filesystem does not — a flat keyspace with prefixes, and a
/// conditional read — so a lake reader can be tested without a network.
#[derive(Debug, Default, Clone)]
pub struct MemoryObjectStore {
    bucket: String,
    objects: Arc<std::sync::Mutex<BTreeMap<String, Vec<u8>>>>,
}

impl MemoryObjectStore {
    /// An empty bucket.
    pub fn new(bucket: impl Into<String>) -> MemoryObjectStore {
        MemoryObjectStore {
            bucket: bucket.into(),
            objects: Arc::new(std::sync::Mutex::new(BTreeMap::new())),
        }
    }

    /// Put an object.
    pub fn insert(&self, key: &str, body: impl Into<Vec<u8>>) {
        self.objects
            .lock()
            .expect("the object lock")
            .insert(key.to_owned(), body.into());
    }

    /// How many objects it holds.
    pub fn len(&self) -> usize {
        self.objects.lock().expect("the object lock").len()
    }

    /// Whether it holds nothing.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

fn etag(body: &[u8]) -> String {
    // A content hash, so the same bytes give the same tag. FNV-1a is enough for
    // a conditional read; this is not a security boundary.
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in body {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{hash:016x}")
}

impl ObjectStore for MemoryObjectStore {
    fn get(&self, key: &str) -> ConnectResult<Vec<u8>> {
        self.objects
            .lock()
            .expect("the object lock")
            .get(key)
            .cloned()
            .ok_or_else(|| {
                ConnectError::permanent(format!("s3://{}/{key} does not exist", self.bucket))
            })
    }

    fn get_range(&self, key: &str, start: u64, len: u64) -> ConnectResult<Vec<u8>> {
        let objects = self.objects.lock().expect("the object lock");
        let body = objects.get(key).ok_or_else(|| {
            ConnectError::permanent(format!("s3://{}/{key} does not exist", self.bucket))
        })?;
        let start = start as usize;
        let end = start.saturating_add(len as usize).min(body.len());
        if start > body.len() {
            return Err(ConnectError::permanent(format!(
                "a range starting at {start} is past the {} bytes of {key}",
                body.len()
            )));
        }
        Ok(body[start..end].to_vec())
    }

    fn list(&self, prefix: &str) -> ConnectResult<Vec<ObjectMeta>> {
        let objects = self.objects.lock().expect("the object lock");
        Ok(objects
            .iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .map(|(key, body)| ObjectMeta {
                key: key.clone(),
                len: body.len() as u64,
                modified_ms: None,
                etag: Some(etag(body)),
            })
            .collect())
    }

    fn head(&self, key: &str) -> ConnectResult<Option<ObjectMeta>> {
        let objects = self.objects.lock().expect("the object lock");
        Ok(objects.get(key).map(|body| ObjectMeta {
            key: key.to_owned(),
            len: body.len() as u64,
            modified_ms: None,
            etag: Some(etag(body)),
        }))
    }

    fn put(&self, key: &str, body: &[u8]) -> ConnectResult<String> {
        let tag = etag(body);
        self.objects
            .lock()
            .expect("the object lock")
            .insert(key.to_owned(), body.to_vec());
        Ok(tag)
    }

    fn bucket(&self) -> &str {
        &self.bucket
    }
}
