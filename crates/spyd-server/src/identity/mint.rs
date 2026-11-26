//! Server-minted, short-lived session tokens.
//!
//! A browser SSO login cannot hand back a long-lived shared secret: the whole
//! point is that the session is a bearer credential with the IdP's authority
//! behind it. A minted token is therefore a real, signed, expiring credential:
//!
//! ```text
//! base64url({"alg":"HS256","kid":"<8 hex>","typ":"spyddb-session+json"})
//!   "." base64url({"iss":"spyddb","aud":"<audience>","sub":"<user>",...,"exp":<secs>,"jti":"<id>"})
//!   "." base64url(HMAC-SHA256(header || "." || claims))
//! ```
//!
//! It is a JWT so any standard tooling can inspect it, but it is verified by
//! [`TokenSigner::verify`] with its *own* key and its *own* audience, never by
//! the federated JWT verifier; that keeps an IdP key from ever validating a
//! SpydDB session.
//!
//! Properties:
//!
//! - The key is 32 random bytes from the OS, or bytes loaded from a file. A
//!   file that is too short is refused rather than stretched.
//! - `kid` names the key, so a rotation is detectable and a token whose `kid`
//!   is not the current one is refused rather than tried against every key.
//! - Verification is constant time (HMAC comparison via `ring` inside
//!   `jsonwebtoken`) and always checks `exp` and `aud`.
//! - A token carries the roles the IdP login resolved, so nothing is
//!   re-derived at request time; the engine still refuses a role that does not
//!   exist in the catalog.

use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

use jsonwebtoken::{Algorithm, DecodingKey, EncodingKey, Header, Validation, decode, encode};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use spyd_core::types::datum::Value;

use crate::{ClientIdentity, MintedConfig};

const MAX_REVOKED_TOKENS: usize = 16_384;

/// The claims a minted token carries.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct MintedClaims {
    /// Always `spyddb`; a token minted by another deployment is refused.
    pub(crate) iss: String,
    /// The realm, so a token cannot be replayed against another deployment.
    pub(crate) aud: String,
    /// The principal.
    pub(crate) sub: String,
    /// The roles the IdP login resolved.
    #[serde(default)]
    pub(crate) roles: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) tenant: Option<u64>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub(crate) attributes: std::collections::BTreeMap<String, Value>,
    /// Issued at, in seconds.
    pub(crate) iat: u64,
    /// Expiry, in seconds.
    pub(crate) exp: u64,
    /// A unique identifier, so an audit record can tie a request to a login.
    pub(crate) jti: String,
    /// The provider that performed the login.
    #[serde(default)]
    pub(crate) provider: String,
}

/// A signing key and its identifier.
struct SigningKey {
    kid: String,
    secret: Vec<u8>,
}

impl std::fmt::Debug for SigningKey {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SigningKey")
            .field("kid", &self.kid)
            .field("secret", &"<redacted>")
            .finish()
    }
}

/// The minting and verification facility.
pub(crate) struct TokenSigner {
    current: SigningKey,
    audience: String,
    lifetime: std::time::Duration,
    revoked: Mutex<HashMap<String, u64>>,
}

impl std::fmt::Debug for TokenSigner {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TokenSigner")
            .field("kid", &self.current.kid)
            .field("audience", &self.audience)
            .field("lifetime_secs", &self.lifetime.as_secs())
            .finish()
    }
}

impl TokenSigner {
    pub(crate) fn build(configuration: &MintedConfig) -> Result<TokenSigner, String> {
        let secret = match &configuration.key_file {
            Some(path) => {
                let bytes = std::fs::read(path).map_err(|error| {
                    format!(
                        "the minted-token key cannot be read ({}): {error}",
                        path.display()
                    )
                })?;
                if bytes.len() < 32 {
                    return Err("the minted-token key is shorter than 32 bytes".to_owned());
                }
                if bytes.len() > 4096 {
                    return Err("the minted-token key is longer than 4096 bytes".to_owned());
                }
                bytes
            }
            None => {
                let mut bytes = vec![0u8; 32];
                getrandom::getrandom(&mut bytes).map_err(|error| {
                    format!("the minted-token key cannot be generated: {error}")
                })?;
                bytes
            }
        };
        if configuration.audience.is_empty() {
            return Err("`identity.minted.audience` is empty".to_owned());
        }
        let lifetime = std::time::Duration::from_secs(configuration.lifetime_secs);
        if lifetime.is_zero() || lifetime > std::time::Duration::from_secs(24 * 60 * 60) {
            return Err("`identity.minted.lifetime_secs` must be between 1 and 86400".to_owned());
        }
        Ok(TokenSigner {
            current: SigningKey {
                kid: key_id(&secret),
                secret,
            },
            audience: configuration.audience.clone(),
            lifetime,
            revoked: Mutex::new(HashMap::new()),
        })
    }

    /// Build a runtime signer with an ephemeral key when password authentication
    /// needs session tokens and `identity.minted` is not explicitly configured.
    pub(crate) fn ephemeral(audience: &str) -> Result<TokenSigner, String> {
        let audience = if audience.is_empty() {
            "spyddb".to_owned()
        } else {
            audience.to_owned()
        };
        TokenSigner::build(&MintedConfig {
            audience,
            key_file: None,
            lifetime_secs: 3600,
        })
    }

    /// The configured lifetime of a minted token.
    pub(crate) fn lifetime(&self) -> std::time::Duration {
        self.lifetime
    }

    /// Mint a token for a principal. The clock is read once.
    pub(crate) fn mint(
        &self,
        user: &str,
        roles: &[String],
        tenant: Option<u64>,
        attributes: &std::collections::BTreeMap<String, Value>,
        provider: &str,
    ) -> Result<String, String> {
        if user.is_empty() {
            return Err("a minted token needs a user".to_owned());
        }
        let now = unix_now()?;
        let jti = random_id()?;
        let claims = MintedClaims {
            iss: "spyddb".to_owned(),
            aud: self.audience.clone(),
            sub: user.to_owned(),
            roles: roles.to_vec(),
            tenant,
            attributes: attributes.clone(),
            iat: now,
            exp: now.saturating_add(self.lifetime.as_secs()),
            jti,
            provider: provider.to_owned(),
        };
        let mut header = Header::new(Algorithm::HS256);
        header.kid = Some(self.current.kid.clone());
        header.typ = Some("spyddb-session+json".to_owned());
        encode(
            &header,
            &claims,
            &EncodingKey::from_secret(&self.current.secret),
        )
        .map_err(|_| "the session token cannot be signed".to_owned())
    }

    /// Mint a token without a clock read, for a fixture.
    pub fn mint_for_test(
        &self,
        user: &str,
        roles: &[String],
        tenant: Option<u64>,
        provider: &str,
    ) -> Result<String, String> {
        self.mint(
            user,
            roles,
            tenant,
            &std::collections::BTreeMap::new(),
            provider,
        )
    }

    /// Mint a token at an explicit time, for the tests.
    #[cfg(test)]
    pub(crate) fn mint_at(
        &self,
        user: &str,
        roles: &[String],
        tenant: Option<u64>,
        attributes: &std::collections::BTreeMap<String, Value>,
        provider: &str,
        now: u64,
    ) -> Result<String, String> {
        let jti = random_id()?;
        let claims = MintedClaims {
            iss: "spyddb".to_owned(),
            aud: self.audience.clone(),
            sub: user.to_owned(),
            roles: roles.to_vec(),
            tenant,
            attributes: attributes.clone(),
            iat: now,
            exp: now.saturating_add(self.lifetime.as_secs()),
            jti,
            provider: provider.to_owned(),
        };
        let mut header = Header::new(Algorithm::HS256);
        header.kid = Some(self.current.kid.clone());
        header.typ = Some("spyddb-session+json".to_owned());
        encode(
            &header,
            &claims,
            &EncodingKey::from_secret(&self.current.secret),
        )
        .map_err(|_| "the session token cannot be signed".to_owned())
    }

    fn decode_claims(&self, token: &str) -> Option<MintedClaims> {
        if token.len() > 16 * 1024 {
            return None;
        }
        let header = jsonwebtoken::decode_header(token).ok()?;
        if header.alg != Algorithm::HS256 {
            return None;
        }
        if header.typ.as_deref() != Some("spyddb-session+json") {
            return None;
        }
        if header.kid.as_deref() != Some(self.current.kid.as_str()) {
            return None;
        }
        let mut validation = Validation::new(Algorithm::HS256);
        validation.set_required_spec_claims(&["exp", "aud", "iss"]);
        validation.set_audience(&[self.audience.as_str()]);
        validation.set_issuer(&["spyddb"]);
        validation.leeway = 0;
        validation.validate_nbf = false;
        let data = decode::<MintedClaims>(
            token,
            &DecodingKey::from_secret(&self.current.secret),
            &validation,
        )
        .ok()?;
        Some(data.claims)
    }

    /// Verify a minted token and turn it into an identity.
    ///
    /// The token is only considered if its `kid` is the current key, it has not
    /// been revoked, and its signature, issuer, audience, and expiry verify.
    pub(crate) fn verify(&self, token: &str) -> Option<ClientIdentity> {
        let claims = self.decode_claims(token)?;
        if claims.sub.is_empty() {
            return None;
        }
        if self.revoked.lock().contains_key(&claims.jti) {
            return None;
        }
        Some(ClientIdentity {
            token: token.to_owned(),
            user: claims.sub,
            roles: claims.roles,
            tenant: claims.tenant,
            attributes: claims.attributes,
        })
    }

    /// Revoke a minted session token until its expiration timestamp.
    pub(crate) fn revoke(&self, token: &str) -> bool {
        let Some(claims) = self.decode_claims(token) else {
            return false;
        };
        let now = unix_now().unwrap_or(0);
        let mut revoked = self.revoked.lock();
        revoked.retain(|_, exp| *exp > now);
        if revoked.len() >= MAX_REVOKED_TOKENS
            && let Some(oldest_jti) = revoked
                .iter()
                .min_by_key(|(_, exp)| *exp)
                .map(|(jti, _)| jti.clone())
        {
            revoked.remove(&oldest_jti);
        }
        revoked.insert(claims.jti, claims.exp);
        true
    }
}

/// The `kid` for a key: the first eight hex characters of its SHA-256 digest.
fn key_id(secret: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(secret);
    digest[..4]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn unix_now() -> Result<u64, String> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs())
        .map_err(|_| "the system clock is before the Unix epoch".to_owned())
}

fn random_id() -> Result<String, String> {
    let mut bytes = [0u8; 16];
    getrandom::getrandom(&mut bytes)
        .map_err(|error| format!("a token identifier cannot be generated: {error}"))?;
    Ok(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn signer() -> TokenSigner {
        TokenSigner::build(&MintedConfig {
            audience: "spyddb".to_owned(),
            key_file: None,
            lifetime_secs: 300,
        })
        .unwrap()
    }

    #[test]
    fn a_minted_token_round_trips() {
        let signer = signer();
        let token = signer
            .mint(
                "alice",
                &["reader".to_owned()],
                Some(7),
                &std::collections::BTreeMap::new(),
                "oidc:corp",
            )
            .unwrap();
        let identity = signer.verify(&token).expect("the token verifies");
        assert_eq!(identity.user, "alice");
        assert_eq!(identity.roles, vec!["reader".to_owned()]);
        assert_eq!(identity.tenant, Some(7));
    }

    #[test]
    fn a_tampered_token_is_refused() {
        let signer = signer();
        let token = signer
            .mint(
                "alice",
                &[],
                None,
                &std::collections::BTreeMap::new(),
                "test",
            )
            .unwrap();
        let mut bytes = token.into_bytes();
        let index = bytes.len() - 3;
        bytes[index] = if bytes[index] == b'A' { b'B' } else { b'A' };
        let tampered = String::from_utf8(bytes).unwrap();
        assert!(signer.verify(&tampered).is_none());
    }

    #[test]
    fn an_expired_token_is_refused() {
        let signer = signer();
        let token = signer
            .mint_at(
                "alice",
                &[],
                None,
                &std::collections::BTreeMap::new(),
                "test",
                1_000,
            )
            .unwrap();
        assert!(signer.verify(&token).is_none());
    }

    #[test]
    fn a_token_from_another_audience_is_refused() {
        let signer = signer();
        let other = TokenSigner::build(&MintedConfig {
            audience: "another".to_owned(),
            key_file: None,
            lifetime_secs: 300,
        })
        .unwrap();
        // A token minted by `other` has a different key, so it fails the
        // signature first; mint with the shared key shape and a foreign
        // audience to exercise the audience check itself.
        let now = unix_now().unwrap();
        let claims = MintedClaims {
            iss: "spyddb".to_owned(),
            aud: "another".to_owned(),
            sub: "alice".to_owned(),
            roles: Vec::new(),
            tenant: None,
            attributes: Default::default(),
            iat: now,
            exp: now + 60,
            jti: "x".to_owned(),
            provider: "test".to_owned(),
        };
        let mut header = Header::new(Algorithm::HS256);
        header.kid = Some(signer.current.kid.clone());
        header.typ = Some("spyddb-session+json".to_owned());
        let token = encode(
            &header,
            &claims,
            &EncodingKey::from_secret(&signer.current.secret),
        )
        .unwrap();
        assert!(signer.verify(&token).is_none());
        assert!(other.verify(&token).is_none());
    }

    #[test]
    fn a_static_jwt_is_not_a_minted_token() {
        let signer = signer();
        let now = unix_now().unwrap();
        let claims = MintedClaims {
            iss: "spyddb".to_owned(),
            aud: "spyddb".to_owned(),
            sub: "alice".to_owned(),
            roles: Vec::new(),
            tenant: None,
            attributes: Default::default(),
            iat: now,
            exp: now + 60,
            jti: "x".to_owned(),
            provider: "test".to_owned(),
        };
        // No `typ` header: it must not be accepted as a session.
        let token = encode(
            &Header::new(Algorithm::HS256),
            &claims,
            &EncodingKey::from_secret(&signer.current.secret),
        )
        .unwrap();
        assert!(signer.verify(&token).is_none());
    }

    #[test]
    fn a_revoked_token_is_refused() {
        let signer = signer();
        let token = signer
            .mint(
                "alice",
                &["admin".to_owned()],
                None,
                &std::collections::BTreeMap::new(),
                "scram",
            )
            .unwrap();
        assert!(signer.verify(&token).is_some());
        assert!(!signer.revoke("not-a-valid-token"));
        assert!(signer.revoke(&token));
        assert!(signer.verify(&token).is_none());
    }
}
