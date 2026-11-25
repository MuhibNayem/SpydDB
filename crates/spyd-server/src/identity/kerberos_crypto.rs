//! Kerberos 5 primitives: keytab reading and the `aes*-cts-hmac-sha1-96` profile.
//!
//! # Scope
//!
//! Pure Rust for `aes256-cts-hmac-sha1-96` (etype 18) and
//! `aes128-cts-hmac-sha1-96` (etype 17), the two enctypes Active Directory and
//! MIT Kerberos emit by default. RC4-HMAC (etype 23) is refused with an
//! explicit error: it needs a different keystream and checksum profile, and a
//! half-implemented RC4 would be a security bug rather than a feature.
//!
//! # Cryptography
//!
//! - Key derivation is RFC 3961 §5.1: `DK(base, usage || 0xAA)` for the
//!   encryption key, `|| 0x55` for the integrity key, `|| 0x99` for the
//!   checksum key. `DK` is n-fold followed by AES in ECB mode.
//! - CBC with ciphertext stealing is [`cts`] (RustCrypto), which carries the
//!   RFC 3962 vectors as its own test suite; the tests here re-check two of
//!   them so a dependency change cannot silently alter the profile.
//! - HMAC-SHA1 truncated to 96 bits, as the profile requires.
//!
//! # Keytab
//!
//! The MIT keytab format (`0x0502`): a version word followed by entries of
//! `num_components:u16`, `realm:counted-string`, `components:counted-string*n`,
//! `name_type:u32`, `timestamp:u32`, `vno:u8`, `key_type:u16`, `key_len:u16`,
//! `key:bytes`, `size:u32`. The file's byte order is decided by the version
//! word, because MIT writes native-endian data.

use aes::{Aes128, Aes256};
use cipher::{BlockEncrypt, InnerIvInit, KeyInit};
use cts::{CbcCs3Dec, Decrypt};
#[cfg(test)]
use cts::{CbcCs3Enc, Encrypt};
use hmac::{Hmac, Mac};
use sha1::Sha1;
use zeroize::Zeroize;

/// `aes128-cts-hmac-sha1-96`.
pub(crate) const ETYPE_AES128: i32 = 17;
/// `aes256-cts-hmac-sha1-96`.
pub(crate) const ETYPE_AES256: i32 = 18;

/// The largest keytab the server will read.
const MAX_KEYTAB_BYTES: usize = 1024 * 1024;
/// The largest key the profile can use.
const MAX_KEY_BYTES: usize = 64;
/// The block size of AES, and therefore of the confounder.
const BLOCK: usize = 16;
/// The truncated HMAC length of the profile.
const MAC_BYTES: usize = 12;

/// A service key from the keytab.
#[derive(Clone)]
pub(crate) struct ServiceKey {
    pub(crate) enctype: i32,
    pub(crate) bytes: Vec<u8>,
}

impl std::fmt::Debug for ServiceKey {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ServiceKey")
            .field("enctype", &self.enctype)
            .field("bytes", &"<redacted>")
            .finish()
    }
}

impl Drop for ServiceKey {
    fn drop(&mut self) {
        self.bytes.zeroize();
    }
}

/// The reason a Kerberos decryption was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CryptoError {
    /// The enctype is not one the acceptor implements.
    UnsupportedEnctype(i32),
    /// The key length does not match the enctype.
    BadKeyLength,
    /// The ciphertext is too short to hold a confounder and a checksum.
    Truncated,
    /// The integrity check failed, which means the key is wrong or the data
    /// was modified.
    Integrity,
}

impl std::fmt::Display for CryptoError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CryptoError::UnsupportedEnctype(enctype) => {
                write!(
                    formatter,
                    "the enctype {enctype} is not supported by this acceptor"
                )
            }
            CryptoError::BadKeyLength => {
                formatter.write_str("the key length does not match the enctype")
            }
            CryptoError::Truncated => formatter.write_str("the ciphertext is too short"),
            CryptoError::Integrity => formatter.write_str("the integrity check failed"),
        }
    }
}

/// The enctype number for a key length.
#[cfg(test)]
pub(crate) fn enctype_for_key(key: &[u8]) -> Result<i32, CryptoError> {
    match key.len() {
        16 => Ok(ETYPE_AES128),
        32 => Ok(ETYPE_AES256),
        _ => Err(CryptoError::BadKeyLength),
    }
}

/// Encrypt `plaintext` under the AES-CTS profile.
///
/// Only the tests need encryption: a server never issues a ticket. It is
/// compiled for tests so the acceptor can be exercised against a ticket built
/// with the same primitives it verifies.
#[cfg(test)]
///
/// The output is `ciphertext || HMAC-SHA1-96(Ki, confounder || plaintext)`,
/// where a random 16-byte confounder is prepended before encryption. `usage` is
/// the Kerberos key usage number.
pub(crate) fn encrypt(key: &[u8], usage: u32, plaintext: &[u8]) -> Result<Vec<u8>, CryptoError> {
    if key.len() != 16 && key.len() != 32 {
        return Err(CryptoError::BadKeyLength);
    }
    let mut confounder = [0u8; BLOCK];
    getrandom::getrandom(&mut confounder).map_err(|_| CryptoError::Truncated)?;
    let mut clear = Vec::with_capacity(BLOCK + plaintext.len());
    clear.extend_from_slice(&confounder);
    clear.extend_from_slice(plaintext);
    let integrity = derive(key, usage, 0x55)?;
    let encryption = derive(key, usage, 0xAA)?;
    let mut ciphertext = cts_encrypt(&encryption, &clear)?;
    let mut mac = hmac_sha1(&integrity, &clear);
    mac.truncate(MAC_BYTES);
    ciphertext.extend_from_slice(&mac);
    confounder.zeroize();
    clear.zeroize();
    Ok(ciphertext)
}

/// Decrypt and verify a ciphertext produced by [`encrypt`].
pub(crate) fn decrypt(key: &[u8], usage: u32, ciphertext: &[u8]) -> Result<Vec<u8>, CryptoError> {
    match key.len() {
        16 | 32 => {}
        length => {
            return Err(if length > 32 {
                CryptoError::UnsupportedEnctype(i32::from(length as u16))
            } else {
                CryptoError::BadKeyLength
            });
        }
    }
    if ciphertext.len() < BLOCK + MAC_BYTES {
        return Err(CryptoError::Truncated);
    }
    let split = ciphertext.len() - MAC_BYTES;
    let (encrypted, received_mac) = ciphertext.split_at(split);
    let integrity = derive(key, usage, 0x55)?;
    let encryption = derive(key, usage, 0xAA)?;
    let mut clear = cts_decrypt(&encryption, encrypted)?;
    let mut computed = hmac_sha1(&integrity, &clear);
    computed.truncate(MAC_BYTES);
    if !crate::constant_time_equal(&computed, received_mac) {
        clear.zeroize();
        return Err(CryptoError::Integrity);
    }
    let plaintext = clear.split_off(BLOCK);
    clear.zeroize();
    Ok(plaintext)
}

/// The keyed checksum (type 15/16, `hmac-sha1-96-aes*`) over `data`.
///
/// A bare AP-REQ carries GSSAPI channel-binding checksum type `0x8003` instead;
/// this keyed form is used by the ticket-construction tests.
#[cfg(test)]
pub(crate) fn checksum(
    key: &[u8],
    usage: u32,
    data: &[u8],
) -> Result<[u8; MAC_BYTES], CryptoError> {
    let checksum_key = derive(key, usage, 0x99)?;
    let mut mac = hmac_sha1(&checksum_key, data);
    mac.truncate(MAC_BYTES);
    let mut out = [0u8; MAC_BYTES];
    out.copy_from_slice(&mac);
    Ok(out)
}

/// The checksum type number that goes with a key.
#[cfg(test)]
pub(crate) fn checksum_type(key: &[u8]) -> Result<i32, CryptoError> {
    match enctype_for_key(key)? {
        ETYPE_AES128 => Ok(15),
        ETYPE_AES256 => Ok(16),
        other => Err(CryptoError::UnsupportedEnctype(other)),
    }
}

/// RFC 3961 `DK(base, usage || octet)`.
pub(crate) fn derive(key: &[u8], usage: u32, octet: u8) -> Result<Vec<u8>, CryptoError> {
    let mut constant = [0u8; 5];
    constant[..4].copy_from_slice(&usage.to_be_bytes());
    constant[4] = octet;
    let folded: [u8; BLOCK] = n_fold(&constant, 128)?
        .try_into()
        .map_err(|_| CryptoError::BadKeyLength)?;
    let mut derived = Vec::with_capacity(key.len() + BLOCK);
    let mut input = folded;
    while derived.len() < key.len() {
        let block = aes_encrypt_block(key, &input)?;
        derived.extend_from_slice(&block);
        input = block;
    }
    derived.truncate(key.len());
    Ok(derived)
}

fn aes_encrypt_block(key: &[u8], block: &[u8; BLOCK]) -> Result<[u8; BLOCK], CryptoError> {
    let mut out = *block;
    match key.len() {
        16 => {
            let cipher = Aes128::new_from_slice(key).map_err(|_| CryptoError::BadKeyLength)?;
            cipher.encrypt_block((&mut out).into());
        }
        32 => {
            let cipher = Aes256::new_from_slice(key).map_err(|_| CryptoError::BadKeyLength)?;
            cipher.encrypt_block((&mut out).into());
        }
        _ => return Err(CryptoError::BadKeyLength),
    }
    Ok(out)
}

fn aes_decrypt_block(key: &[u8], block: &[u8; BLOCK]) -> Result<[u8; BLOCK], CryptoError> {
    use cipher::BlockDecrypt;
    let mut out = *block;
    match key.len() {
        16 => {
            let cipher = Aes128::new_from_slice(key).map_err(|_| CryptoError::BadKeyLength)?;
            cipher.decrypt_block((&mut out).into());
        }
        32 => {
            let cipher = Aes256::new_from_slice(key).map_err(|_| CryptoError::BadKeyLength)?;
            cipher.decrypt_block((&mut out).into());
        }
        _ => return Err(CryptoError::BadKeyLength),
    }
    Ok(out)
}

fn hmac_sha1(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = <Hmac<Sha1> as Mac>::new_from_slice(key).expect("HMAC accepts any key length");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

/// CBC with ciphertext stealing (CS3), zero initial vector. The helper returns
/// exactly `plaintext.len()` bytes, which is why the profile does not pad.
#[cfg(test)]
fn cts_encrypt(key: &[u8], plaintext: &[u8]) -> Result<Vec<u8>, CryptoError> {
    // RFC 3962: a message of at most one block is a single AES block (ECB).
    // The RustCrypto CS3 mode is defined only for more than one block.
    if plaintext.len() <= BLOCK {
        let mut block = [0u8; BLOCK];
        block[..plaintext.len()].copy_from_slice(plaintext);
        return Ok(aes_encrypt_block(key, &block)?.to_vec());
    }
    let mut buffer = plaintext.to_vec();
    let iv = [0u8; BLOCK];
    match key.len() {
        16 => {
            let cipher = Aes128::new_from_slice(key).map_err(|_| CryptoError::BadKeyLength)?;
            CbcCs3Enc::inner_iv_init(cipher, &iv.into())
                .encrypt(&mut buffer)
                .map_err(|_| CryptoError::Truncated)?;
        }
        32 => {
            let cipher = Aes256::new_from_slice(key).map_err(|_| CryptoError::BadKeyLength)?;
            CbcCs3Enc::inner_iv_init(cipher, &iv.into())
                .encrypt(&mut buffer)
                .map_err(|_| CryptoError::Truncated)?;
        }
        _ => return Err(CryptoError::BadKeyLength),
    }
    Ok(buffer)
}

fn cts_decrypt(key: &[u8], ciphertext: &[u8]) -> Result<Vec<u8>, CryptoError> {
    if ciphertext.len() <= BLOCK {
        let mut block = [0u8; BLOCK];
        block[..ciphertext.len()].copy_from_slice(ciphertext);
        return Ok(aes_decrypt_block(key, &block)?.to_vec());
    }
    let mut buffer = ciphertext.to_vec();
    let iv = [0u8; BLOCK];
    match key.len() {
        16 => {
            let cipher = Aes128::new_from_slice(key).map_err(|_| CryptoError::BadKeyLength)?;
            CbcCs3Dec::inner_iv_init(cipher, &iv.into())
                .decrypt(&mut buffer)
                .map_err(|_| CryptoError::Truncated)?;
        }
        32 => {
            let cipher = Aes256::new_from_slice(key).map_err(|_| CryptoError::BadKeyLength)?;
            CbcCs3Dec::inner_iv_init(cipher, &iv.into())
                .decrypt(&mut buffer)
                .map_err(|_| CryptoError::Truncated)?;
        }
        _ => return Err(CryptoError::BadKeyLength),
    }
    Ok(buffer)
}

/// RFC 3961 n-fold.
///
/// The input is replicated to the least common multiple of the input and
/// output bit lengths, each repetition rotated right by a further 13 bits, and
/// the `bits_out`-bit chunks are added with one's-complement (end-around carry)
/// addition.
pub(crate) fn n_fold(input: &[u8], bits_out: usize) -> Result<Vec<u8>, CryptoError> {
    let in_bits = input.len() * 8;
    if in_bits == 0 || bits_out == 0 || !bits_out.is_multiple_of(8) || bits_out > 1024 {
        return Err(CryptoError::BadKeyLength);
    }
    let out_bytes = bits_out / 8;
    let total = lcm(in_bits, bits_out);
    let mut accumulator = vec![0u8; out_bytes];
    // Walk the replicated bit string in `bits_out`-bit chunks.
    let mut chunk = vec![0u8; out_bytes];
    for chunk_start in (0..total).step_by(bits_out) {
        chunk.iter_mut().for_each(|byte| *byte = 0);
        for bit in 0..bits_out {
            let position = chunk_start + bit;
            let repetition = position / in_bits;
            let offset = position % in_bits;
            // Each repetition is rotated right by 13 bits.
            let rotation = (repetition * 13) % in_bits;
            let source = (offset + in_bits - rotation) % in_bits;
            let value = (input[source / 8] >> (7 - (source % 8))) & 1;
            chunk[bit / 8] |= value << (7 - (bit % 8));
        }
        add_end_around(&mut accumulator, &chunk);
    }
    Ok(accumulator)
}

/// One's-complement addition of two equal-length big-endian byte strings.
fn add_end_around(accumulator: &mut [u8], addend: &[u8]) {
    let mut carry = 0u16;
    for index in (0..accumulator.len()).rev() {
        let sum = u16::from(accumulator[index]) + u16::from(addend[index]) + carry;
        accumulator[index] = sum as u8;
        carry = sum >> 8;
    }
    while carry > 0 {
        for index in (0..accumulator.len()).rev() {
            let sum = u16::from(accumulator[index]) + carry;
            accumulator[index] = sum as u8;
            carry = sum >> 8;
            if carry == 0 {
                break;
            }
        }
    }
}

fn lcm(left: usize, right: usize) -> usize {
    fn gcd(mut a: usize, mut b: usize) -> usize {
        while b != 0 {
            let remainder = a % b;
            a = b;
            b = remainder;
        }
        a
    }
    left / gcd(left, right) * right
}

/// One keytab entry.
#[derive(Debug, Clone)]
pub(crate) struct KeytabEntry {
    pub(crate) realm: String,
    pub(crate) principal: String,
    pub(crate) enctype: i32,
    /// The key version, recorded so a rotated keytab entry can be identified.
    #[allow(dead_code)]
    pub(crate) kvno: u8,
    pub(crate) key: ServiceKey,
}

/// Read a MIT keytab and return every entry.
pub(crate) fn read_keytab(bytes: &[u8]) -> Result<Vec<KeytabEntry>, String> {
    if bytes.len() > MAX_KEYTAB_BYTES {
        return Err("the keytab is larger than the bound".to_owned());
    }
    if bytes.len() < 2 {
        return Err("the keytab is too short".to_owned());
    }
    let big_endian = match [bytes[0], bytes[1]] {
        [0x05, 0x02] => true,
        [0x02, 0x05] => false,
        _ => return Err("the keytab version is not 0x0502".to_owned()),
    };
    let mut cursor = Cursor {
        bytes,
        offset: 2,
        big_endian,
    };
    let mut entries = Vec::new();
    while cursor.remaining() > 0 {
        if cursor.remaining() < 4 {
            return Err("the keytab ends inside an entry".to_owned());
        }
        let start = cursor.offset;
        let components = usize::from(cursor.u16()?);
        if components > 64 {
            return Err("a keytab entry has too many components".to_owned());
        }
        let realm = cursor.counted_string()?;
        let mut parts = Vec::with_capacity(components);
        for _ in 0..components {
            parts.push(cursor.counted_string()?);
        }
        let _name_type = cursor.u32()?;
        let _timestamp = cursor.u32()?;
        let kvno = cursor.u8()?;
        let enctype = i32::from(cursor.u16()?);
        let key_len = usize::from(cursor.u16()?);
        if key_len > MAX_KEY_BYTES {
            return Err("a keytab key is larger than the bound".to_owned());
        }
        let key = cursor.take(key_len)?.to_vec();
        // `size` counts the entry *excluding* the size word itself, so it is
        // measured before the word is read.
        let consumed = cursor.offset - start;
        let size = cursor.u32()?;
        if usize::try_from(size).ok() != Some(consumed) {
            return Err("a keytab entry size is inconsistent".to_owned());
        }
        if enctype != ETYPE_AES128 && enctype != ETYPE_AES256 {
            // An entry the acceptor cannot use is skipped rather than treated
            // as a configuration error: a keytab normally carries several.
            continue;
        }
        if key.len() != 16 && key.len() != 32 {
            return Err("a keytab key has an impossible length".to_owned());
        }
        let principal = parts.join("/");
        if principal.len() > 512 || realm.len() > 256 {
            return Err("a keytab principal is too long".to_owned());
        }
        entries.push(KeytabEntry {
            realm,
            principal,
            enctype,
            kvno,
            key: ServiceKey {
                enctype,
                bytes: key,
            },
        });
        if entries.len() > 1024 {
            return Err("the keytab has too many entries".to_owned());
        }
    }
    if entries.is_empty() {
        return Err("the keytab has no AES entry".to_owned());
    }
    Ok(entries)
}

struct Cursor<'a> {
    bytes: &'a [u8],
    offset: usize,
    big_endian: bool,
}

impl Cursor<'_> {
    fn remaining(&self) -> usize {
        self.bytes.len().saturating_sub(self.offset)
    }

    fn take(&mut self, length: usize) -> Result<&[u8], String> {
        if self.remaining() < length {
            return Err("the keytab ends inside a field".to_owned());
        }
        let slice = &self.bytes[self.offset..self.offset + length];
        self.offset += length;
        Ok(slice)
    }

    fn u8(&mut self) -> Result<u8, String> {
        Ok(self.take(1)?[0])
    }

    fn u16(&mut self) -> Result<u16, String> {
        let bytes: [u8; 2] = self.take(2)?.try_into().expect("two bytes");
        Ok(if self.big_endian {
            u16::from_be_bytes(bytes)
        } else {
            u16::from_le_bytes(bytes)
        })
    }

    fn u32(&mut self) -> Result<u32, String> {
        let bytes: [u8; 4] = self.take(4)?.try_into().expect("four bytes");
        Ok(if self.big_endian {
            u32::from_be_bytes(bytes)
        } else {
            u32::from_le_bytes(bytes)
        })
    }

    fn counted_string(&mut self) -> Result<String, String> {
        let length = usize::from(self.u16()?);
        if length > 1024 {
            return Err("a keytab string is too long".to_owned());
        }
        let bytes = self.take(length)?;
        String::from_utf8(bytes.to_vec()).map_err(|_| "a keytab string is not UTF-8".to_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(value: &str) -> Vec<u8> {
        let cleaned: String = value
            .chars()
            .filter(|character| !character.is_whitespace())
            .collect();
        (0..cleaned.len())
            .step_by(2)
            .map(|index| u8::from_str_radix(&cleaned[index..index + 2], 16).unwrap())
            .collect()
    }

    #[test]
    fn n_fold_matches_the_rfc_vectors() {
        assert_eq!(
            n_fold(b"012345", 64).unwrap()[..8],
            hex("be072631276b1955")[..8]
        );
        assert_eq!(
            n_fold(b"password", 56).unwrap()[..7],
            hex("78a07b6caf85fa")[..7]
        );
        assert_eq!(
            n_fold(b"Rough Consensus, and Running Code", 64).unwrap()[..8],
            hex("bb6ed30870b7f0e0")[..8]
        );
        assert_eq!(
            n_fold(b"kerberos", 128).unwrap()[..16],
            hex("6b65726265726f737b9b5b2b93132b93")[..16]
        );
    }

    #[test]
    fn rfc3962_ciphertext_stealing_vectors() {
        let key = hex("636869636b656e207465726979616b69");
        let cases: [(&str, &str); 3] = [
            (
                "4920776f756c64206c696b652074686520",
                "c6353568f2bf8cb4d8a580362da7ff7f97",
            ),
            (
                "4920776f756c64206c696b65207468652047656e6572616c2047617527732043",
                "39312523a78662d5be7fcbcc98ebf5a897687268d6ecccc0c07b25e25ecfe584",
            ),
            (
                "4920776f756c64206c696b65207468652047656e6572616c20476175277320436869636b656e2c20706c656173652c",
                "97687268d6ecccc0c07b25e25ecfe584b3fffd940c16a18c1b5549d2f838029e39312523a78662d5be7fcbcc98ebf5",
            ),
        ];
        for (plaintext, ciphertext) in cases {
            let plaintext = hex(plaintext);
            let expected = hex(ciphertext);
            assert_eq!(cts_encrypt(&key, &plaintext).unwrap(), expected);
            assert_eq!(cts_decrypt(&key, &expected).unwrap(), plaintext);
        }
    }

    #[test]
    fn a_kerberos_round_trip_verifies_the_integrity_key() {
        let key = hex("636869636b656e207465726979616b69");
        let ciphertext = encrypt(&key, 2, b"ticket-part").unwrap();
        assert_eq!(decrypt(&key, 2, &ciphertext).unwrap(), b"ticket-part");
        assert_eq!(decrypt(&key, 3, &ciphertext), Err(CryptoError::Integrity));
        let mut damaged = ciphertext.clone();
        damaged[0] ^= 1;
        assert_eq!(decrypt(&key, 2, &damaged), Err(CryptoError::Integrity));
    }

    #[test]
    fn keyed_checksums_carry_the_right_type() {
        let short = [3u8; 16];
        let long = [4u8; 32];
        assert_eq!(checksum_type(&short).unwrap(), 15);
        assert_eq!(checksum_type(&long).unwrap(), 16);
        assert_eq!(enctype_for_key(&short).unwrap(), ETYPE_AES128);
        assert_eq!(enctype_for_key(&long).unwrap(), ETYPE_AES256);
        let left = checksum(&long, 10, b"data").unwrap();
        let right = checksum(&long, 10, b"data").unwrap();
        assert_eq!(left, right);
        let other = checksum(&long, 11, b"data").unwrap();
        assert_ne!(left, other);
    }

    #[test]
    fn an_unsupported_key_length_is_refused() {
        assert_eq!(encrypt(&[0u8; 20], 2, b"x"), Err(CryptoError::BadKeyLength));
        assert_eq!(enctype_for_key(&[0u8; 20]), Err(CryptoError::BadKeyLength));
    }

    #[test]
    fn a_keytab_round_trips() {
        let mut bytes = vec![0x05, 0x02];
        let key = [7u8; 32];
        let mut entry = Vec::new();
        entry.extend_from_slice(&2u16.to_be_bytes());
        entry.extend_from_slice(&(11u16).to_be_bytes());
        entry.extend_from_slice(b"EXAMPLE.COM");
        entry.extend_from_slice(&(b"spyddb".len() as u16).to_be_bytes());
        entry.extend_from_slice(b"spyddb");
        entry.extend_from_slice(&14u16.to_be_bytes());
        entry.extend_from_slice(b"db.example.com");
        entry.extend_from_slice(&1u32.to_be_bytes());
        entry.extend_from_slice(&0u32.to_be_bytes());
        entry.push(3);
        entry.extend_from_slice(&18u16.to_be_bytes());
        entry.extend_from_slice(&32u16.to_be_bytes());
        entry.extend_from_slice(&key);
        // The size word counts the entry excluding itself.
        let size = entry.len() as u32;
        entry.extend_from_slice(&size.to_be_bytes());
        bytes.extend_from_slice(&entry);
        let entries = read_keytab(&bytes).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].realm, "EXAMPLE.COM");
        assert_eq!(entries[0].principal, "spyddb/db.example.com");
        assert_eq!(entries[0].enctype, 18);
        assert_eq!(entries[0].key.bytes, key);
        assert_eq!(entries[0].kvno, 3);
    }

    #[test]
    fn a_keytab_without_an_aes_entry_is_refused() {
        let mut bytes = vec![0x05, 0x02];
        let mut entry = Vec::new();
        entry.extend_from_slice(&1u16.to_be_bytes());
        entry.extend_from_slice(&(3u16).to_be_bytes());
        entry.extend_from_slice(b"R");
        entry.extend_from_slice(&(1u16).to_be_bytes());
        entry.extend_from_slice(b"a");
        entry.extend_from_slice(&1u32.to_be_bytes());
        entry.extend_from_slice(&0u32.to_be_bytes());
        entry.push(1);
        entry.extend_from_slice(&23u16.to_be_bytes());
        entry.extend_from_slice(&16u16.to_be_bytes());
        entry.extend_from_slice(&[1u8; 16]);
        let size = entry.len() as u32;
        entry.extend_from_slice(&size.to_be_bytes());
        bytes.extend_from_slice(&entry);
        assert!(read_keytab(&bytes).is_err());
    }

    #[test]
    fn a_truncated_keytab_is_refused() {
        assert!(read_keytab(&[0x05, 0x02, 0x00]).is_err());
        assert!(read_keytab(b"nope").is_err());
    }
}
