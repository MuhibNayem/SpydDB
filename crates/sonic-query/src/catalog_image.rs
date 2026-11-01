//! A versioned, chunked image of the whole catalog.
//!
//! The live catalog is a set of ordinary keys, changed outside the row
//! transaction protocol. A logical restore must rewind it with the data, so
//! every catalog change also writes this image as versioned data:
//!
//! - one small manifest carrying the chunk count, length, and CRC32C;
//! - one chunk per 4 KiB of the encoded entries.
//!
//! Each image write is part of the same atomic batch as the catalog change.
//! A restore to a sequence or timestamp therefore sees the catalog image that
//! was committed at that point, not the catalog from the backup time.

use std::collections::BTreeMap;

use sonic_core::{SonicError, SonicResult};
use sonic_storage::BatchOperation;

use crate::catalog::Catalog;

const DATA_NAMESPACE: u8 = 0x02;
const MARKER: u8 = 0x7E;
const MANIFEST_KIND: u8 = 0;
const CHUNK_KIND: u8 = 1;
const IMAGE_MAGIC: &[u8; 4] = b"CIMG";
const MANIFEST_MAGIC: &[u8; 4] = b"CIM1";
const VERSION: u8 = 1;
const CHUNK_BYTES: usize = 4 * 1024;

/// The catalog entries carried by one image.
pub(crate) type CatalogEntries = Vec<(Vec<u8>, Vec<u8>)>;

pub(crate) fn manifest_key(sequence: u64) -> Vec<u8> {
    let mut key = vec![DATA_NAMESPACE, 0, 0, 0, 0, MARKER, MANIFEST_KIND];
    key.extend_from_slice(&sequence.to_be_bytes());
    key
}

fn chunk_key(sequence: u64, index: u32) -> Vec<u8> {
    let mut key = vec![DATA_NAMESPACE, 0, 0, 0, 0, MARKER, CHUNK_KIND];
    key.extend_from_slice(&sequence.to_be_bytes());
    key.extend_from_slice(&index.to_be_bytes());
    key
}

fn image_key(key: &[u8]) -> Option<(u64, Option<u32>)> {
    if key.len() < 15 || key[..6] != [DATA_NAMESPACE, 0, 0, 0, 0, MARKER] {
        return None;
    }
    let sequence = u64::from_be_bytes(key[7..15].try_into().ok()?);
    match key[6] {
        MANIFEST_KIND if key.len() == 15 => Some((sequence, None)),
        CHUNK_KIND if key.len() == 19 => Some((
            sequence,
            Some(u32::from_be_bytes(key[15..19].try_into().ok()?)),
        )),
        _ => None,
    }
}

/// The catalog image writes that belong with one catalog change.
pub(crate) fn operations(catalog: &Catalog, sequence: u64) -> SonicResult<Vec<BatchOperation>> {
    let entries = catalog.snapshot_entries()?;
    let mut image = Vec::new();
    image.extend_from_slice(IMAGE_MAGIC);
    image.push(VERSION);
    image.extend_from_slice(&(entries.len() as u32).to_le_bytes());
    for operation in entries {
        let BatchOperation::Put { key, value } = operation else {
            return Err(SonicError::Internal(
                "a catalog snapshot contains a deletion".to_owned(),
            ));
        };
        image.extend_from_slice(&(key.len() as u32).to_le_bytes());
        image.extend_from_slice(&key);
        image.extend_from_slice(&(value.len() as u32).to_le_bytes());
        image.extend_from_slice(&value);
    }
    let chunks: Vec<&[u8]> = image.chunks(CHUNK_BYTES).collect();
    let mut manifest = Vec::new();
    manifest.extend_from_slice(MANIFEST_MAGIC);
    manifest.push(VERSION);
    manifest.extend_from_slice(&(chunks.len() as u32).to_le_bytes());
    manifest.extend_from_slice(&(image.len() as u32).to_le_bytes());
    manifest.extend_from_slice(&crc32c::crc32c(&image).to_le_bytes());
    let mut operations = Vec::with_capacity(chunks.len() + 1);
    operations.push(BatchOperation::Put {
        key: manifest_key(sequence),
        value: manifest,
    });
    for (index, chunk) in chunks.into_iter().enumerate() {
        operations.push(BatchOperation::Put {
            key: chunk_key(sequence, index as u32),
            value: chunk.to_vec(),
        });
    }
    Ok(operations)
}

/// The commit sequence named by an image key, if it is one.
pub(crate) fn sequence_of(key: &[u8]) -> Option<u64> {
    image_key(key).map(|(sequence, _)| sequence)
}

/// The image values seen during a restore scan, indexed by their exact
/// catalog commit sequence.
#[derive(Default)]
pub(crate) struct Images {
    manifests: BTreeMap<u64, Vec<u8>>,
    chunks: BTreeMap<(u64, u32), Vec<u8>>,
}

impl Images {
    /// Record one image key, if it is one.
    pub(crate) fn observe(&mut self, key: &[u8], value: &[u8]) {
        match image_key(key) {
            Some((sequence, None)) => {
                self.manifests.insert(sequence, value.to_vec());
            }
            Some((sequence, Some(index))) => {
                self.chunks.insert((sequence, index), value.to_vec());
            }
            None => {}
        }
    }

    /// Decode the newest visible image, if any.
    pub(crate) fn newest(&self) -> SonicResult<Option<CatalogEntries>> {
        let Some((&sequence, manifest)) = self.manifests.iter().next_back() else {
            eprintln!("DEBUG: no image manifests");
            return Ok(None);
        };
        eprintln!(
            "DEBUG: newest image {sequence}, manifests {:?}",
            self.manifests.keys().collect::<Vec<_>>()
        );
        let chunks = self
            .chunks
            .range((sequence, 0)..=(sequence, u32::MAX))
            .map(|((_, index), value)| (*index, value.clone()))
            .collect();
        let entries = decode(manifest, &chunks)?;
        eprintln!(
            "DEBUG: image {sequence} entries {:?}",
            entries.iter().map(|(key, _)| key).collect::<Vec<_>>()
        );
        Ok(Some(entries))
    }
}

/// Decode a complete image. A missing chunk, a length mismatch, or a bad
/// checksum is corruption, never a partially applied catalog.
pub(crate) fn decode(
    manifest: &[u8],
    chunks: &BTreeMap<u32, Vec<u8>>,
) -> SonicResult<CatalogEntries> {
    if manifest.len() < 17 || !manifest.starts_with(MANIFEST_MAGIC) || manifest[4] != VERSION {
        return Err(corrupt("the catalog image manifest is not valid"));
    }
    let count = u32::from_le_bytes(manifest[5..9].try_into().expect("four bytes")) as usize;
    let length = u32::from_le_bytes(manifest[9..13].try_into().expect("four bytes")) as usize;
    let checksum = u32::from_le_bytes(manifest[13..17].try_into().expect("four bytes"));
    if chunks.len() < count {
        return Err(corrupt("the catalog image is missing a chunk"));
    }
    let mut image = Vec::with_capacity(length);
    for index in 0..count {
        let chunk = chunks
            .get(&(index as u32))
            .ok_or_else(|| corrupt("the catalog image is missing a chunk"))?;
        if image.len().saturating_add(chunk.len()) > length {
            return Err(corrupt("the catalog image is longer than its manifest"));
        }
        image.extend_from_slice(chunk);
    }
    if image.len() != length {
        return Err(corrupt("the catalog image is shorter than its manifest"));
    }
    if crc32c::crc32c(&image) != checksum {
        return Err(corrupt("the catalog image checksum does not match"));
    }
    if image.len() < 5 || &image[..4] != IMAGE_MAGIC || image[4] != VERSION {
        return Err(corrupt("the catalog image is not valid"));
    }
    let mut rest = &image[5..];
    let count = take_u32(&mut rest)? as usize;
    let mut entries = Vec::with_capacity(count);
    for _ in 0..count {
        let key_len = take_u32(&mut rest)? as usize;
        if rest.len() < key_len {
            return Err(corrupt("a catalog image key is truncated"));
        }
        let key = rest[..key_len].to_vec();
        rest = &rest[key_len..];
        let value_len = take_u32(&mut rest)? as usize;
        if rest.len() < value_len {
            return Err(corrupt("a catalog image value is truncated"));
        }
        let value = rest[..value_len].to_vec();
        rest = &rest[value_len..];
        entries.push((key, value));
    }
    if !rest.is_empty() {
        return Err(corrupt("a catalog image has trailing bytes"));
    }
    Ok(entries)
}

fn take_u32(input: &mut &[u8]) -> SonicResult<u32> {
    if input.len() < 4 {
        return Err(corrupt("a catalog image is truncated"));
    }
    let value = u32::from_le_bytes(input[..4].try_into().expect("four bytes"));
    *input = &input[4..];
    Ok(value)
}

fn corrupt(message: &str) -> SonicError {
    SonicError::Corruption(message.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entries() -> Vec<(Vec<u8>, Vec<u8>)> {
        vec![(vec![1, 0], vec![1, b'h']), (vec![1, 1, 0], vec![1, b'c'])]
    }

    fn image_bytes(entries: &[(Vec<u8>, Vec<u8>)]) -> Vec<u8> {
        let mut image = Vec::new();
        image.extend_from_slice(IMAGE_MAGIC);
        image.push(VERSION);
        image.extend_from_slice(&(entries.len() as u32).to_le_bytes());
        for (key, value) in entries {
            image.extend_from_slice(&(key.len() as u32).to_le_bytes());
            image.extend_from_slice(key);
            image.extend_from_slice(&(value.len() as u32).to_le_bytes());
            image.extend_from_slice(value);
        }
        image
    }

    #[test]
    fn a_manifest_round_trips_the_entries() {
        let entries = entries();
        let image = image_bytes(&entries);
        let chunks: Vec<&[u8]> = image.chunks(CHUNK_BYTES).collect();
        let mut manifest = Vec::new();
        manifest.extend_from_slice(MANIFEST_MAGIC);
        manifest.push(VERSION);
        manifest.extend_from_slice(&(chunks.len() as u32).to_le_bytes());
        manifest.extend_from_slice(&(image.len() as u32).to_le_bytes());
        manifest.extend_from_slice(&crc32c::crc32c(&image).to_le_bytes());
        let chunks: BTreeMap<u32, Vec<u8>> = chunks
            .into_iter()
            .enumerate()
            .map(|(index, chunk)| (index as u32, chunk.to_vec()))
            .collect();
        assert_eq!(decode(&manifest, &chunks).unwrap(), entries);
        let mut damaged = chunks;
        damaged.get_mut(&0).unwrap()[0] ^= 1;
        assert!(decode(&manifest, &damaged).is_err());
    }
}
