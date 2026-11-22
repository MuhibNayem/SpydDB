//! Key management and authenticated value envelopes for column encryption.
//!
//! A keyring holds a 32-byte AES-256-GCM-SIV key for each key identifier. The
//! active key encrypts new values, while older keys remain available for
//! decryption during rotation. Values carry the key identifier and a fresh
//! 96-bit nonce; the identifier and envelope domain are authenticated as
//! associated data, so a value cannot be moved to another key by editing the
//! header.
//!
//! This module is the storage-independent foundation. It does not yet mark a
//! catalog field as encrypted; the row codec and planner integration must use
//! these envelopes before the configuration switch is allowed on.

use std::collections::BTreeMap;
use std::io::Write;
use std::path::Path;

use aes_gcm_siv::aead::{Aead, Payload};
use aes_gcm_siv::{Aes256GcmSiv, KeyInit, Nonce};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use sonic_core::{SonicError, SonicResult};
use zeroize::Zeroize;

const ENVELOPE_MAGIC: &[u8; 4] = b"ENV1";
const AAD_DOMAIN: &[u8] = b"sonicdb-column-encryption-v1";
const NONCE_BYTES: usize = 12;
const KEY_BYTES: usize = 32;

/// A durable ring of encryption keys.
#[derive(Clone)]
pub struct Keyring {
    active: u32,
    keys: BTreeMap<u32, [u8; KEY_BYTES]>,
    blind_key: [u8; KEY_BYTES],
}

impl std::fmt::Debug for Keyring {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Keyring")
            .field("active", &self.active)
            .field("keys", &"<redacted>")
            .finish()
    }
}

impl Drop for Keyring {
    fn drop(&mut self) {
        for key in self.keys.values_mut() {
            key.zeroize();
        }
        self.blind_key.zeroize();
    }
}

#[derive(Serialize, Deserialize)]
struct KeyFile {
    format: u32,
    active: u32,
    keys: Vec<KeyEntry>,
    #[serde(default)]
    blind_key: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct KeyEntry {
    id: u32,
    key: String,
}

impl Keyring {
    /// Create a keyring with one randomly generated active key.
    pub fn generate() -> SonicResult<Keyring> {
        let mut key = [0u8; KEY_BYTES];
        getrandom::getrandom(&mut key).map_err(|error| {
            SonicError::Internal(format!("the encryption key cannot be generated: {error}"))
        })?;
        let mut blind_key = [0u8; KEY_BYTES];
        getrandom::getrandom(&mut blind_key).map_err(|error| {
            SonicError::Internal(format!("the blind-index key cannot be generated: {error}"))
        })?;
        let mut keys = BTreeMap::new();
        keys.insert(1, key);
        Ok(Keyring {
            active: 1,
            keys,
            blind_key,
        })
    }

    /// Load a keyring from its private JSON file, or from the environment
    /// variable named by `env:VARIABLE`.
    pub fn load(path: &Path) -> SonicResult<Keyring> {
        if let Some(variable) = path.to_str().and_then(|path| path.strip_prefix("env:")) {
            let value = std::env::var(variable).map_err(|error| {
                SonicError::InvalidArgument(format!(
                    "the keyring environment variable `{variable}` cannot be read: {error}"
                ))
            })?;
            return Keyring::from_json(value.as_bytes());
        }
        sonic_storage::security::ensure_private_file(path)?;
        let bytes = std::fs::read(path).map_err(|error| {
            SonicError::InvalidArgument(format!("the keyring cannot be read: {error}"))
        })?;
        Keyring::from_json(&bytes)
    }

    /// Parse a keyring from its JSON representation.
    pub fn from_json(bytes: &[u8]) -> SonicResult<Keyring> {
        let file: KeyFile = serde_json::from_slice(bytes).map_err(|error| {
            SonicError::InvalidArgument(format!("the keyring is not valid JSON: {error}"))
        })?;
        if file.format != 1 {
            return Err(SonicError::InvalidArgument(format!(
                "the keyring format {} is not supported",
                file.format
            )));
        }
        let mut keys = BTreeMap::new();
        for entry in file.keys {
            let decoded = BASE64.decode(entry.key).map_err(|error| {
                SonicError::InvalidArgument(format!(
                    "the key {} is not valid base64: {error}",
                    entry.id
                ))
            })?;
            if decoded.len() != KEY_BYTES {
                return Err(SonicError::InvalidArgument(format!(
                    "the key {} is {} bytes, not {KEY_BYTES}",
                    entry.id,
                    decoded.len()
                )));
            }
            let mut key = [0u8; KEY_BYTES];
            key.copy_from_slice(&decoded);
            if keys.insert(entry.id, key).is_some() {
                return Err(SonicError::InvalidArgument(format!(
                    "the key identifier {} appears twice",
                    entry.id
                )));
            }
        }
        if !keys.contains_key(&file.active) {
            return Err(SonicError::InvalidArgument(
                "the active key identifier is not in the keyring".to_owned(),
            ));
        }
        let blind_key = match file.blind_key {
            Some(encoded) => {
                let decoded = BASE64.decode(encoded).map_err(|error| {
                    SonicError::InvalidArgument(format!(
                        "the blind-index key is not valid base64: {error}"
                    ))
                })?;
                if decoded.len() != KEY_BYTES {
                    return Err(SonicError::InvalidArgument(
                        "the blind-index key has the wrong length".to_owned(),
                    ));
                }
                let mut key = [0u8; KEY_BYTES];
                key.copy_from_slice(&decoded);
                key
            }
            None => derive_blind_key(
                keys.get(&file.active)
                    .expect("the active key was checked above"),
            ),
        };
        Ok(Keyring {
            active: file.active,
            keys,
            blind_key,
        })
    }

    /// Write the keyring atomically to a private file.
    pub fn save(&self, path: &Path) -> SonicResult<()> {
        let file = KeyFile {
            format: 1,
            active: self.active,
            keys: self
                .keys
                .iter()
                .map(|(id, key)| KeyEntry {
                    id: *id,
                    key: BASE64.encode(key),
                })
                .collect(),
            blind_key: Some(BASE64.encode(self.blind_key)),
        };
        let bytes = serde_json::to_vec_pretty(&file).map_err(|error| {
            SonicError::Internal(format!("the keyring cannot be encoded: {error}"))
        })?;
        let temporary = path.with_extension("tmp");
        let mut output = sonic_storage::security::open_private_file(&temporary)?;
        output.write_all(&bytes).map_err(SonicError::Io)?;
        output.sync_all().map_err(SonicError::Io)?;
        drop(output);
        std::fs::rename(&temporary, path).map_err(SonicError::Io)?;
        Ok(())
    }

    /// A deterministic keyed token for equality search.
    ///
    /// The blind key is independent of the encryption key rotation, so
    /// rotating encryption does not invalidate existing blind-index entries.
    pub fn blind(&self, value: &[u8], aad: &[u8]) -> [u8; 32] {
        let mut mac = <Hmac<Sha256> as Mac>::new_from_slice(&self.blind_key)
            .expect("HMAC accepts a 32-byte key");
        mac.update(aad);
        mac.update(&[0]);
        mac.update(value);
        mac.finalize().into_bytes().into()
    }

    /// A process-local key for deterministic tokenization masks.
    pub fn tokenization_key(&self) -> [u8; 32] {
        self.blind(b"mask-tokenization-key", b"sonicdb-tokenization-v1")
    }

    /// The identifier of the key used for new ciphertext.
    pub fn active_key_id(&self) -> u32 {
        self.active
    }

    /// Number of keys available for decryption.
    pub fn key_count(&self) -> usize {
        self.keys.len()
    }

    /// Generate a new key with the next identifier and make it active.
    pub fn rotate_random(&mut self) -> SonicResult<u32> {
        let id = self
            .keys
            .keys()
            .max()
            .copied()
            .unwrap_or(0)
            .checked_add(1)
            .ok_or_else(|| {
                SonicError::InvalidArgument("the key identifiers are exhausted".to_owned())
            })?;
        let mut key = [0u8; KEY_BYTES];
        getrandom::getrandom(&mut key).map_err(|error| {
            SonicError::Internal(format!("the encryption key cannot be generated: {error}"))
        })?;
        self.rotate(id, key)?;
        Ok(id)
    }

    /// Add a key and make it active. The old keys stay available for reads.
    pub fn rotate(&mut self, id: u32, key: [u8; KEY_BYTES]) -> SonicResult<()> {
        if self.keys.contains_key(&id) {
            return Err(SonicError::InvalidArgument(format!(
                "the key identifier {id} already exists"
            )));
        }
        self.keys.insert(id, key);
        self.active = id;
        Ok(())
    }

    /// Remove a non-active key from the ring, refusing to remove the key
    /// that new values still use.
    pub fn retire(&mut self, id: u32) -> SonicResult<()> {
        if id == self.active {
            return Err(SonicError::InvalidArgument(
                "the active encryption key cannot be retired".to_owned(),
            ));
        }
        if self.keys.remove(&id).is_none() {
            return Err(SonicError::InvalidArgument(format!(
                "the encryption key {id} is not in the keyring"
            )));
        }
        Ok(())
    }

    /// The identifiers in the ring.
    pub fn key_ids(&self) -> Vec<u32> {
        self.keys.keys().copied().collect()
    }

    /// Encrypt `plaintext` with a fresh nonce and the active key.
    pub fn encrypt(&self, plaintext: &[u8], aad: &[u8]) -> SonicResult<Vec<u8>> {
        let key = self.keys.get(&self.active).ok_or_else(|| {
            SonicError::Corruption("the active encryption key is missing".to_owned())
        })?;
        let cipher = Aes256GcmSiv::new_from_slice(key).map_err(|_| {
            SonicError::Internal("the encryption key has the wrong length".to_owned())
        })?;
        let mut nonce = [0u8; NONCE_BYTES];
        getrandom::getrandom(&mut nonce).map_err(|error| {
            SonicError::Internal(format!("the encryption nonce cannot be generated: {error}"))
        })?;
        let associated = associated_data(self.active, aad);
        let ciphertext = cipher
            .encrypt(
                Nonce::from_slice(&nonce),
                Payload {
                    msg: plaintext,
                    aad: &associated,
                },
            )
            .map_err(|_| SonicError::Internal("value encryption failed".to_owned()))?;
        let mut envelope = Vec::with_capacity(4 + 4 + NONCE_BYTES + ciphertext.len());
        envelope.extend_from_slice(ENVELOPE_MAGIC);
        envelope.extend_from_slice(&self.active.to_le_bytes());
        envelope.extend_from_slice(&nonce);
        envelope.extend_from_slice(&ciphertext);
        Ok(envelope)
    }

    /// Decrypt an envelope, accepting both the active key and rotation keys.
    pub fn decrypt(&self, envelope: &[u8], aad: &[u8]) -> SonicResult<Vec<u8>> {
        if envelope.len() < 4 + 4 + NONCE_BYTES + 16 || &envelope[..4] != ENVELOPE_MAGIC {
            return Err(SonicError::Corruption(
                "the encrypted value has no valid envelope".to_owned(),
            ));
        }
        let id = u32::from_le_bytes(
            envelope[4..8]
                .try_into()
                .expect("the envelope header has four bytes"),
        );
        let key = self.keys.get(&id).ok_or_else(|| {
            SonicError::InvalidArgument(format!(
                "the encrypted value names key {id}, which this keyring does not hold"
            ))
        })?;
        let nonce = &envelope[8..8 + NONCE_BYTES];
        let ciphertext = &envelope[8 + NONCE_BYTES..];
        let cipher = Aes256GcmSiv::new_from_slice(key).map_err(|_| {
            SonicError::Corruption("the encryption key has the wrong length".to_owned())
        })?;
        let associated = associated_data(id, aad);
        cipher
            .decrypt(
                Nonce::from_slice(nonce),
                Payload {
                    msg: ciphertext,
                    aad: &associated,
                },
            )
            .map_err(|_| {
                SonicError::Corruption(
                    "the encrypted value failed authentication or was modified".to_owned(),
                )
            })
    }
}

fn derive_blind_key(key: &[u8; KEY_BYTES]) -> [u8; KEY_BYTES] {
    let mut mac = <Hmac<Sha256> as Mac>::new_from_slice(key).expect("HMAC accepts a 32-byte key");
    mac.update(b"sonicdb-blind-index-v1");
    mac.finalize().into_bytes().into()
}

/// Render a deterministic tokenization mask value.
pub(crate) fn tokenize_with_key(key: &[u8; 32], value: &[u8], tenant: Option<u64>) -> String {
    let mut mac = <Hmac<Sha256> as Mac>::new_from_slice(key).expect("HMAC accepts a 32-byte key");
    mac.update(b"sonicdb-tokenization-v1");
    if let Some(tenant) = tenant {
        mac.update(b"tenant");
        mac.update(&tenant.to_le_bytes());
    }
    mac.update(value);
    BASE64.encode(mac.finalize().into_bytes())
}

fn associated_data(key_id: u32, caller: &[u8]) -> Vec<u8> {
    let mut associated = Vec::with_capacity(AAD_DOMAIN.len() + 4 + caller.len());
    associated.extend_from_slice(AAD_DOMAIN);
    associated.extend_from_slice(&key_id.to_le_bytes());
    associated.extend_from_slice(caller);
    associated
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_value_round_trips_and_each_nonce_is_fresh() {
        let keyring = Keyring::generate().unwrap();
        let first = keyring.encrypt(b"secret", b"collection=users").unwrap();
        let second = keyring.encrypt(b"secret", b"collection=users").unwrap();
        assert_ne!(first, second);
        assert_eq!(
            keyring.decrypt(&first, b"collection=users").unwrap(),
            b"secret"
        );
        assert!(keyring.decrypt(&first, b"collection=other").is_err());
        assert!(keyring.decrypt(&second, b"collection=users").is_ok());
    }

    #[test]
    fn tampering_and_a_missing_key_are_refused() {
        let keyring = Keyring::generate().unwrap();
        let mut envelope = keyring.encrypt(b"secret", b"row=1").unwrap();
        let last = envelope.len() - 1;
        envelope[last] ^= 1;
        assert!(keyring.decrypt(&envelope, b"row=1").is_err());

        let mut other = Keyring::generate().unwrap();
        other.rotate(2, [7u8; KEY_BYTES]).unwrap();
        let envelope = other.encrypt(b"secret", b"row=1").unwrap();
        assert!(keyring.decrypt(&envelope, b"row=1").is_err());
    }

    #[test]
    fn rotation_keeps_old_values_readable_and_saves_all_keys() {
        let directory = tempfile::TempDir::new().unwrap();
        let path = directory.path().join("keys.json");
        let mut keyring = Keyring::generate().unwrap();
        let old = keyring.encrypt(b"old", b"row=1").unwrap();
        keyring.rotate(2, [9u8; KEY_BYTES]).unwrap();
        let new = keyring.encrypt(b"new", b"row=2").unwrap();
        assert_eq!(keyring.active_key_id(), 2);
        assert_eq!(keyring.key_count(), 2);
        assert_eq!(keyring.decrypt(&old, b"row=1").unwrap(), b"old");
        assert_eq!(keyring.decrypt(&new, b"row=2").unwrap(), b"new");
        keyring.save(&path).unwrap();
        let loaded = Keyring::load(&path).unwrap();
        assert_eq!(loaded.active_key_id(), 2);
        assert_eq!(loaded.key_count(), 2);
        assert_eq!(loaded.decrypt(&old, b"row=1").unwrap(), b"old");
    }

    #[test]
    fn a_keyring_file_with_a_bad_key_length_is_refused() {
        let directory = tempfile::TempDir::new().unwrap();
        let path = directory.path().join("keys.json");
        std::fs::write(
            &path,
            br#"{"format":1,"active":1,"keys":[{"id":1,"key":"AA=="}]}"#,
        )
        .unwrap();
        assert!(Keyring::load(&path).is_err());
    }
}
