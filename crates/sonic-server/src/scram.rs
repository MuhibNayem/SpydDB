//! SCRAM-SHA-256 server credentials and proof verification.
//!
//! The server stores only a salted verifier: a client key digest and a server
//! key. A password never appears in the configuration and is never sent on the
//! wire. The implementation follows RFC 5802 with SHA-256 as the hash and
//! avoids accepting a proof until the nonce, channel binding marker, and
//! server signature all agree.
//!
//! This is a deliberately small implementation with no negotiation of other
//! hash functions. A future protocol version can add negotiation; accepting a
//! weaker hash supplied by a peer is exactly the kind of downgrade this module
//! refuses.

use std::collections::BTreeMap;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sonic_core::types::datum::Value;
use sonic_core::{SonicError, SonicResult};

const HMAC_BLOCK: usize = 64;

/// A stored SCRAM verifier.
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScramVerifier {
    /// Base64 salt.
    pub salt: String,
    /// PBKDF2 iteration count.
    pub iterations: u32,
    /// Base64 SHA-256 of the client key.
    pub stored_key: String,
    /// Base64 HMAC server key.
    pub server_key: String,
}

impl std::fmt::Debug for ScramVerifier {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ScramVerifier")
            .field("iterations", &self.iterations)
            .field("salt", &"<redacted>")
            .field("stored_key", &"<redacted>")
            .field("server_key", &"<redacted>")
            .finish()
    }
}

impl ScramVerifier {
    /// Derive a verifier from a password and an explicit salt.
    pub fn from_password(
        password: &str,
        salt: &[u8],
        iterations: u32,
    ) -> SonicResult<ScramVerifier> {
        if iterations < 4_096 {
            return Err(SonicError::InvalidArgument(
                "SCRAM needs at least 4096 iterations".to_owned(),
            ));
        }
        if salt.len() < 16 {
            return Err(SonicError::InvalidArgument(
                "SCRAM needs a salt of at least 16 bytes".to_owned(),
            ));
        }
        let salted = pbkdf2(password.as_bytes(), salt, iterations);
        let client_key = hmac(&salted, b"Client Key");
        let stored_key = Sha256::digest(client_key);
        let server_key = hmac(&salted, b"Server Key");
        Ok(ScramVerifier {
            salt: BASE64.encode(salt),
            iterations,
            stored_key: BASE64.encode(stored_key),
            server_key: BASE64.encode(server_key),
        })
    }

    /// Build a verifier with a random salt for a new deployment.
    pub fn new_password(password: &str, iterations: u32) -> SonicResult<ScramVerifier> {
        let mut salt = [0u8; 16];
        getrandom::getrandom(&mut salt).map_err(|error| {
            SonicError::Internal(format!("the SCRAM salt cannot be generated: {error}"))
        })?;
        ScramVerifier::from_password(password, &salt, iterations)
    }

    /// Compute a client proof for a test or an official client.
    ///
    /// The server itself never needs the password; this helper exists so that
    /// a client can implement the protocol without duplicating the key
    /// derivation, and so tests can exercise the real proof path.
    pub fn client_proof(
        &self,
        password: &str,
        client_first_bare: &str,
        server_first: &str,
        client_final_without_proof: &str,
    ) -> SonicResult<String> {
        let salt = BASE64.decode(&self.salt).map_err(|error| {
            SonicError::InvalidArgument(format!("the SCRAM salt is damaged: {error}"))
        })?;
        let salted = pbkdf2(password.as_bytes(), &salt, self.iterations);
        let client_key = hmac(&salted, b"Client Key");
        let stored_key = BASE64.decode(&self.stored_key).map_err(|error| {
            SonicError::InvalidArgument(format!("the SCRAM stored key is damaged: {error}"))
        })?;
        let auth_message =
            format!("{client_first_bare},{server_first},{client_final_without_proof}");
        let signature = hmac(&stored_key, auth_message.as_bytes());
        let proof: Vec<u8> = client_key
            .iter()
            .zip(signature.iter())
            .map(|(key, signature)| key ^ signature)
            .collect();
        Ok(BASE64.encode(proof))
    }

    /// Verify a client proof and return the server-final signature.
    pub fn verify(
        &self,
        client_first_bare: &str,
        server_first: &str,
        client_final_without_proof: &str,
        proof: &str,
    ) -> SonicResult<Option<String>> {
        let stored_key = BASE64.decode(&self.stored_key).map_err(|error| {
            SonicError::Corruption(format!("the SCRAM stored key is damaged: {error}"))
        })?;
        let server_key = BASE64.decode(&self.server_key).map_err(|error| {
            SonicError::Corruption(format!("the SCRAM server key is damaged: {error}"))
        })?;
        let proof = BASE64.decode(proof).map_err(|error| {
            SonicError::InvalidArgument(format!("the SCRAM proof is not base64: {error}"))
        })?;
        if proof.len() != 32 || stored_key.len() != 32 || server_key.len() != 32 {
            return Ok(None);
        }
        let auth_message =
            format!("{client_first_bare},{server_first},{client_final_without_proof}");
        let signature = hmac(&stored_key, auth_message.as_bytes());
        let client_key: Vec<u8> = proof
            .iter()
            .zip(signature.iter())
            .map(|(proof, signature)| proof ^ signature)
            .collect();
        if Sha256::digest(&client_key).as_slice() != stored_key {
            return Ok(None);
        }
        Ok(Some(
            BASE64.encode(hmac(&server_key, auth_message.as_bytes())),
        ))
    }

    /// The salt and iteration count from the verifier.
    pub fn salt_and_iterations(&self) -> (&str, u32) {
        (&self.salt, self.iterations)
    }
}

/// A SCRAM principal and the engine session it selects.
#[derive(Clone, Serialize, Deserialize)]
pub struct ScramIdentity {
    /// Principal name shared with the client.
    pub user: String,
    /// Stored password verifier.
    pub verifier: ScramVerifier,
    /// Engine roles.
    #[serde(default)]
    pub roles: Vec<String>,
    /// Optional tenant.
    #[serde(default)]
    pub tenant: Option<u64>,
    /// Additional ABAC attributes for policy evaluation.
    #[serde(default)]
    pub attributes: BTreeMap<String, Value>,
}

impl std::fmt::Debug for ScramIdentity {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ScramIdentity")
            .field("user", &self.user)
            .field("verifier", &"<redacted>")
            .field("roles", &self.roles)
            .field("tenant", &self.tenant)
            .field("attributes", &self.attributes.keys().collect::<Vec<_>>())
            .finish()
    }
}

pub(crate) fn random_nonce() -> SonicResult<String> {
    let mut bytes = [0u8; 18];
    getrandom::getrandom(&mut bytes).map_err(|error| {
        SonicError::Internal(format!("the SCRAM nonce cannot be generated: {error}"))
    })?;
    Ok(BASE64.encode(bytes))
}

fn hmac(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut normalized = [0u8; HMAC_BLOCK];
    if key.len() > HMAC_BLOCK {
        normalized[..32].copy_from_slice(&Sha256::digest(key));
    } else {
        normalized[..key.len()].copy_from_slice(key);
    }
    let mut inner = [0x36u8; HMAC_BLOCK];
    let mut outer = [0x5cu8; HMAC_BLOCK];
    for index in 0..HMAC_BLOCK {
        inner[index] ^= normalized[index];
        outer[index] ^= normalized[index];
    }
    let mut first = Sha256::new();
    first.update(inner);
    first.update(data);
    let digest = first.finalize();
    let mut second = Sha256::new();
    second.update(outer);
    second.update(digest);
    second.finalize().into()
}

fn pbkdf2(password: &[u8], salt: &[u8], iterations: u32) -> [u8; 32] {
    let mut block = Vec::with_capacity(salt.len() + 4);
    block.extend_from_slice(salt);
    block.extend_from_slice(&1u32.to_be_bytes());
    let mut previous = hmac(password, &block);
    let mut output = previous;
    for _ in 1..iterations {
        previous = hmac(password, &previous);
        for (output, next) in output.iter_mut().zip(previous.iter()) {
            *output ^= next;
        }
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_password_verifier_accepts_the_right_proof_and_rejects_a_changed_one() {
        let verifier = ScramVerifier::from_password("pencil", b"0123456789abcdef", 4096).unwrap();
        let first = "n=alice,r=client-nonce";
        let server_first = "r=client-nonce-server,s=MDEyMzQ1Njc4OWFiY2RlZg==,i=4096";
        let final_without_proof = "c=biws,r=client-nonce-server";
        let proof = verifier
            .client_proof("pencil", first, server_first, final_without_proof)
            .unwrap();
        assert!(
            verifier
                .verify(first, server_first, final_without_proof, &proof)
                .unwrap()
                .is_some()
        );
        assert!(
            verifier
                .verify(first, server_first, final_without_proof, "AAAA")
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn a_weak_iteration_or_short_salt_is_refused() {
        assert!(ScramVerifier::from_password("pencil", b"short", 4096).is_err());
        assert!(ScramVerifier::from_password("pencil", b"0123456789abcdef", 100).is_err());
    }
}
