//! Storage-level encryption for pages and log payloads.
//!
//! The key is a 32-byte file that the operator supplies out of band. It is
//! never stored in the data directory and never derived from the store
//! contents. A store opened without the key cannot read encrypted pages or
//! log records; a store opened with the wrong key fails authentication rather
//! than returning damaged plaintext.

use std::fs::File;
use std::io::Read;
use std::path::Path;

use aes_gcm_siv::aead::{Aead, Payload};
use aes_gcm_siv::{Aes256GcmSiv, KeyInit, Nonce};
use parking_lot::RwLock;
use spyd_core::{SpydError, SpydResult};
use zeroize::Zeroize;

use crate::page::{
    DATA_START, PAGE_HEADER_SIZE, PAGE_SIZE, PAGE_TRAILER_SIZE, PAGE_USABLE_END, Page,
};

const KEY_SIZE: usize = 32;
const NONCE_SIZE: usize = 12;
const TAG_SIZE: usize = 16;
const PAGE_NONCE_OFFSET: usize = PAGE_SIZE - PAGE_TRAILER_SIZE;
const PAGE_TAG_OFFSET: usize = PAGE_NONCE_OFFSET + NONCE_SIZE;

/// The active storage key and the old keys retained for decryption.
struct KeySet {
    active: [u8; KEY_SIZE],
    old: Vec<[u8; KEY_SIZE]>,
}

impl Drop for KeySet {
    fn drop(&mut self) {
        self.active.zeroize();
        for key in &mut self.old {
            key.zeroize();
        }
    }
}

/// A 256-bit storage key and the AEAD operations that use it.
///
/// The active key encrypts new pages and log records. Old keys remain
/// available for decryption during a rotation pass, so a crash in the middle
/// of the pass leaves a readable mixture of old and new ciphertext.
pub struct StorageCipher {
    keys: RwLock<KeySet>,
}

impl StorageCipher {
    /// Load a raw 32-byte key file.
    ///
    /// The file must not be readable by group or world on Unix. A key with
    /// broader permissions is refused instead of being used silently.
    pub fn load(path: &Path) -> SpydResult<Self> {
        Self::load_with_old(path, &[])
    }

    /// Load an active key plus the old keys needed during a rotation.
    pub fn load_with_old(active: &Path, old: &[std::path::PathBuf]) -> SpydResult<Self> {
        let active = read_key_file(active)?;
        let mut old_keys = Vec::with_capacity(old.len());
        for path in old {
            old_keys.push(read_key_file(path)?);
        }
        Ok(Self {
            keys: RwLock::new(KeySet {
                active,
                old: old_keys,
            }),
        })
    }

    /// Build a cipher from raw key material.
    pub fn from_key(key: [u8; KEY_SIZE]) -> Self {
        Self {
            keys: RwLock::new(KeySet {
                active: key,
                old: Vec::new(),
            }),
        }
    }

    /// Build a cipher with an active key and retained old keys.
    pub fn from_keys(active: [u8; KEY_SIZE], old: Vec<[u8; KEY_SIZE]>) -> Self {
        Self {
            keys: RwLock::new(KeySet { active, old }),
        }
    }

    /// Make `new_key` the active key and retain the previous active key.
    ///
    /// The caller must persist the new key and keep the previous key in the
    /// configured old-key list until every page and log segment has been
    /// rewritten. This method changes only the in-memory key set.
    pub fn rotate(&self, new_key: [u8; KEY_SIZE]) {
        let mut keys = self.keys.write();
        if keys.active == new_key {
            return;
        }
        let previous = std::mem::replace(&mut keys.active, new_key);
        keys.old.push(previous);
    }

    /// Number of retained old keys.
    pub fn old_key_count(&self) -> usize {
        self.keys.read().old.len()
    }

    /// Build a cipher that can decrypt only with the active key.
    ///
    /// Retirement uses this to prove that no page or log record still needs
    /// an old key. The returned cipher never encrypts with an old key.
    pub fn active_only(&self) -> Self {
        let keys = self.keys.read();
        Self {
            keys: RwLock::new(KeySet {
                active: keys.active,
                old: Vec::new(),
            }),
        }
    }

    pub(crate) fn active_key(&self) -> [u8; KEY_SIZE] {
        self.keys.read().active
    }

    /// Remove every old key after the caller has verified that no ciphertext
    /// still needs one.
    pub fn retire_old_keys(&self) -> usize {
        let mut keys = self.keys.write();
        let count = keys.old.len();
        for key in &mut keys.old {
            key.zeroize();
        }
        keys.old.clear();
        count
    }

    fn seal(&self, nonce: &[u8; NONCE_SIZE], aad: &[u8], plaintext: &[u8]) -> SpydResult<Vec<u8>> {
        let keys = self.keys.read();
        seal_with(&keys.active, nonce, aad, plaintext)
    }

    fn open(
        &self,
        nonce: &[u8; NONCE_SIZE],
        aad: &[u8],
        ciphertext: &[u8],
    ) -> SpydResult<Vec<u8>> {
        let keys = self.keys.read();
        if let Ok(plaintext) = open_with(&keys.active, nonce, aad, ciphertext) {
            return Ok(plaintext);
        }
        for key in &keys.old {
            if let Ok(plaintext) = open_with(key, nonce, aad, ciphertext) {
                return Ok(plaintext);
            }
        }
        Err(SpydError::Corruption(
            "storage authentication failed (wrong key or tampered data)".to_owned(),
        ))
    }

    /// Encrypt a write-ahead log payload.
    pub fn encrypt_wal(
        &self,
        lsn: u64,
        record_type: u8,
        plaintext: &[u8],
    ) -> SpydResult<(Vec<u8>, [u8; NONCE_SIZE])> {
        let nonce = wal_nonce(lsn, record_type);
        let ciphertext = self.seal(&nonce, &wal_aad(lsn, record_type), plaintext)?;
        Ok((ciphertext, nonce))
    }

    /// Decrypt a write-ahead log payload.
    pub fn decrypt_wal(
        &self,
        lsn: u64,
        record_type: u8,
        ciphertext: &[u8],
    ) -> SpydResult<Vec<u8>> {
        let nonce = wal_nonce(lsn, record_type);
        self.open(&nonce, &wal_aad(lsn, record_type), ciphertext)
    }

    /// Encrypt the mutable region of a sealed page in place.
    ///
    /// The caller must have set [`crate::page::PAGE_FLAG_ENCRYPTED`] and
    /// sealed the page before calling this method. The returned bytes are a
    /// complete page with the nonce and tag in its trailer.
    pub fn encrypt_page(&self, page: &Page) -> SpydResult<Vec<u8>> {
        if page.flags() & crate::page::PAGE_FLAG_ENCRYPTED == 0 {
            return Err(SpydError::Internal(
                "attempted to encrypt a page without the encrypted flag".to_owned(),
            ));
        }
        if page.format_version() != crate::page::PAGE_FORMAT_VERSION {
            return Err(SpydError::InvalidArgument(format!(
                "page {} uses format {}, not the current page format",
                page.page_id(),
                page.format_version()
            )));
        }
        let mut nonce = [0u8; NONCE_SIZE];
        getrandom::getrandom(&mut nonce).map_err(|error| {
            SpydError::Internal(format!("cannot obtain a page nonce: {error}"))
        })?;
        let raw = page.as_bytes();
        let sealed = self.seal(
            &nonce,
            &raw[..PAGE_HEADER_SIZE],
            &raw[DATA_START..PAGE_USABLE_END],
        )?;
        let tag = &sealed[sealed.len() - TAG_SIZE..];
        let mut out = vec![0u8; PAGE_SIZE];
        out[..PAGE_HEADER_SIZE].copy_from_slice(&raw[..PAGE_HEADER_SIZE]);
        out[DATA_START..PAGE_USABLE_END].copy_from_slice(&sealed[..sealed.len() - TAG_SIZE]);
        out[PAGE_NONCE_OFFSET..PAGE_NONCE_OFFSET + NONCE_SIZE].copy_from_slice(&nonce);
        out[PAGE_TAG_OFFSET..PAGE_TAG_OFFSET + TAG_SIZE].copy_from_slice(tag);
        Ok(out)
    }

    /// Decrypt a complete page into a normal, checksum-verifiable page.
    pub fn decrypt_page(&self, raw: &[u8]) -> SpydResult<Page> {
        if raw.len() != PAGE_SIZE {
            return Err(SpydError::Corruption(format!(
                "encrypted page buffer must be {PAGE_SIZE} bytes, got {}",
                raw.len()
            )));
        }
        let mut nonce = [0u8; NONCE_SIZE];
        nonce.copy_from_slice(&raw[PAGE_NONCE_OFFSET..PAGE_NONCE_OFFSET + NONCE_SIZE]);
        let tag = &raw[PAGE_TAG_OFFSET..PAGE_TAG_OFFSET + TAG_SIZE];
        let mut sealed = Vec::with_capacity(PAGE_USABLE_END - DATA_START + TAG_SIZE);
        sealed.extend_from_slice(&raw[DATA_START..PAGE_USABLE_END]);
        sealed.extend_from_slice(tag);
        let plaintext = self.open(&nonce, &raw[..PAGE_HEADER_SIZE], &sealed)?;
        let mut page = vec![0u8; PAGE_SIZE];
        page[..PAGE_HEADER_SIZE].copy_from_slice(&raw[..PAGE_HEADER_SIZE]);
        page[DATA_START..PAGE_USABLE_END].copy_from_slice(&plaintext);
        Page::from_bytes(&page)
    }
}

fn read_key_file(path: &Path) -> SpydResult<[u8; KEY_SIZE]> {
    if let Some(variable) = path.to_str().and_then(|path| path.strip_prefix("env:")) {
        let value = std::env::var(variable).map_err(|error| {
            SpydError::InvalidArgument(format!(
                "the storage key environment variable `{variable}` cannot be read: {error}"
            ))
        })?;
        return decode_key(value.as_bytes(), variable);
    }
    let file = File::open(path).map_err(|error| {
        SpydError::InvalidArgument(format!(
            "cannot open storage encryption key {}: {error}",
            path.display()
        ))
    })?;
    read_key_from_file(file, path)
}

pub(crate) fn read_key_from_file(mut file: File, path: &Path) -> SpydResult<[u8; KEY_SIZE]> {
    let mut key = [0u8; KEY_SIZE];
    file.read_exact(&mut key).map_err(|error| {
        key.zeroize();
        SpydError::InvalidArgument(format!(
            "cannot read a 32-byte storage encryption key from {}: {error}",
            path.display()
        ))
    })?;
    let mut extra = [0u8; 1];
    if file.read(&mut extra).map_err(|error| {
        key.zeroize();
        SpydError::InvalidArgument(format!(
            "cannot finish reading storage encryption key {}: {error}",
            path.display()
        ))
    })? != 0
    {
        key.zeroize();
        return Err(SpydError::InvalidArgument(format!(
            "storage encryption key {} is longer than 32 bytes",
            path.display()
        )));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = file.metadata()?.permissions().mode();
        if mode & 0o077 != 0 {
            key.zeroize();
            return Err(SpydError::InvalidArgument(format!(
                "storage encryption key {} is accessible by group or world (mode {:o})",
                path.display(),
                mode & 0o777
            )));
        }
    }
    Ok(key)
}

fn decode_key(value: &[u8], variable: &str) -> SpydResult<[u8; KEY_SIZE]> {
    let mut key = [0u8; KEY_SIZE];
    if value.len() == KEY_SIZE {
        key.copy_from_slice(value);
        return Ok(key);
    }
    if value.len() == KEY_SIZE * 2 {
        for (index, pair) in value.chunks_exact(2).enumerate() {
            let text = std::str::from_utf8(pair).map_err(|_| {
                SpydError::InvalidArgument(format!(
                    "the storage key environment variable `{variable}` is not hexadecimal"
                ))
            })?;
            key[index] = u8::from_str_radix(text, 16).map_err(|_| {
                SpydError::InvalidArgument(format!(
                    "the storage key environment variable `{variable}` is not hexadecimal"
                ))
            })?;
        }
        return Ok(key);
    }
    Err(SpydError::InvalidArgument(format!(
        "the storage key environment variable `{variable}` is not 32 raw bytes or 64 hexadecimal characters"
    )))
}

fn seal_with(
    key: &[u8; KEY_SIZE],
    nonce: &[u8; NONCE_SIZE],
    aad: &[u8],
    plaintext: &[u8],
) -> SpydResult<Vec<u8>> {
    let cipher = Aes256GcmSiv::new_from_slice(key)
        .map_err(|_| SpydError::Internal("invalid storage cipher key length".to_owned()))?;
    cipher
        .encrypt(
            Nonce::from_slice(nonce),
            Payload {
                msg: plaintext,
                aad,
            },
        )
        .map_err(|_| SpydError::Corruption("storage encryption failed".to_owned()))
}

fn open_with(
    key: &[u8; KEY_SIZE],
    nonce: &[u8; NONCE_SIZE],
    aad: &[u8],
    ciphertext: &[u8],
) -> SpydResult<Vec<u8>> {
    let cipher = Aes256GcmSiv::new_from_slice(key)
        .map_err(|_| SpydError::Internal("invalid storage cipher key length".to_owned()))?;
    cipher
        .decrypt(
            Nonce::from_slice(nonce),
            Payload {
                msg: ciphertext,
                aad,
            },
        )
        .map_err(|_| SpydError::Corruption("storage authentication failed".to_owned()))
}

fn wal_nonce(lsn: u64, record_type: u8) -> [u8; NONCE_SIZE] {
    let mut nonce = [0u8; NONCE_SIZE];
    nonce[..8].copy_from_slice(&lsn.to_le_bytes());
    nonce[8] = record_type;
    nonce
}

fn wal_aad(lsn: u64, record_type: u8) -> [u8; 9] {
    let mut aad = [0u8; 9];
    aad[..8].copy_from_slice(&lsn.to_le_bytes());
    aad[8] = record_type;
    aad
}

/// Whether a raw page carries the encrypted flag.
pub fn page_is_encrypted(raw: &[u8]) -> bool {
    raw.len() >= PAGE_HEADER_SIZE && raw[9] & crate::page::PAGE_FLAG_ENCRYPTED != 0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::page::{PAGE_FLAG_ENCRYPTED, PageType};
    use crate::wal::record::{RECORD_HEADER_SIZE, Record, decode_frame_with_cipher};

    fn cipher() -> StorageCipher {
        StorageCipher::from_key([0x5a; KEY_SIZE])
    }

    #[test]
    fn a_page_round_trips_and_tampering_is_detected() {
        let cipher = cipher();
        let mut page = Page::new(1, PageType::Leaf);
        page.insert(0, b"key", b"plaintext-value").unwrap();
        page.set_flags(page.flags() | PAGE_FLAG_ENCRYPTED);
        page.seal();

        let encrypted = cipher.encrypt_page(&page).unwrap();
        assert!(page_is_encrypted(&encrypted));
        assert!(!encrypted.windows(3).any(|window| window == b"key"));
        assert!(
            !encrypted
                .windows(15)
                .any(|window| window == b"plaintext-value")
        );

        let decrypted = cipher.decrypt_page(&encrypted).unwrap();
        assert_eq!(decrypted.as_bytes(), page.as_bytes());

        let mut damaged = encrypted;
        damaged[DATA_START] ^= 0x80;
        assert!(cipher.decrypt_page(&damaged).is_err());
    }

    #[test]
    fn a_wal_record_round_trips_and_tampering_is_detected() {
        let cipher = cipher();
        let record = Record::Put {
            key: b"key".to_vec(),
            value: b"plaintext-value".to_vec(),
        };
        let encoded = record.encode_encrypted(7, &cipher).unwrap();
        assert!(
            !encoded
                .windows(15)
                .any(|window| window == b"plaintext-value")
        );

        let decoded = decode_frame_with_cipher(&encoded, Some(&cipher)).unwrap();
        assert_eq!(decoded.record, record);

        let mut damaged = encoded;
        damaged[RECORD_HEADER_SIZE] ^= 0x80;
        assert!(decode_frame_with_cipher(&damaged, Some(&cipher)).is_err());
    }

    #[test]
    fn a_rotated_key_reads_old_ciphertext_and_writes_new_ciphertext() {
        let old_key = [0x11; KEY_SIZE];
        let new_key = [0x22; KEY_SIZE];
        let cipher = StorageCipher::from_key(old_key);
        let mut old_page = Page::new(1, PageType::Leaf);
        old_page.insert(0, b"old", b"value").unwrap();
        old_page.set_flags(old_page.flags() | PAGE_FLAG_ENCRYPTED);
        old_page.seal();
        let old_ciphertext = cipher.encrypt_page(&old_page).unwrap();

        cipher.rotate(new_key);
        assert_eq!(cipher.old_key_count(), 1);
        assert_eq!(
            cipher.decrypt_page(&old_ciphertext).unwrap().as_bytes(),
            old_page.as_bytes()
        );

        let mut new_page = Page::new(2, PageType::Leaf);
        new_page.insert(0, b"new", b"value").unwrap();
        new_page.set_flags(new_page.flags() | PAGE_FLAG_ENCRYPTED);
        new_page.seal();
        let new_ciphertext = cipher.encrypt_page(&new_page).unwrap();

        let old_only = StorageCipher::from_key(old_key);
        assert!(old_only.decrypt_page(&new_ciphertext).is_err());
        let new_only = StorageCipher::from_key(new_key);
        assert!(new_only.decrypt_page(&old_ciphertext).is_err());
    }
}
