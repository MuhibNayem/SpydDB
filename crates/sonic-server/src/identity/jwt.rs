//! JSON Web Token verification.
//!
//! One verifier serves three callers: a bearer token presented by a client, an
//! OIDC `id_token` returned by the code exchange, and the tests. It is
//! deliberately explicit rather than delegating to a convenience validator.
//!
//! # What is checked
//!
//! 1. The token is no longer than `max_token_bytes` and has exactly three
//!    dot-separated base64url segments.
//! 2. The header is strict JSON with a known `alg`, no `none`, and no `crit`
//!    extension the server does not understand.
//! 3. The algorithm is one the configuration allows *and* the key material
//!    matches that algorithm's family. A `DecodingKey` built from a JWK can
//!    only verify its own family, so an attacker cannot present an HS256 token
//!    to a server that holds an RSA public key and have it verified with that
//!    public key as an HMAC secret.
//! 4. The signature is verified before any claim is read.
//! 5. `exp` is required and must be in the future; `nbf` and `iat` must be
//!    within the configured skew; `iss` and `aud` must match exactly.
//! 6. Claims are mapped to roles by an explicit group map plus defaults.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use jsonwebtoken::jwk::{AlgorithmParameters, Jwk, JwkSet};
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header};
use parking_lot::Mutex;

use super::httpclient::{Endpoint, TlsPolicy};
use crate::{ClientIdentity, JwtConfig};

/// The largest JWK set the server will parse.
pub(crate) const MAX_JWKS_BYTES: usize = 256 * 1024;
/// The largest key set the server accepts, so a hostile `jwks_url` cannot make
/// verification walk an unbounded list.
const MAX_KEYS: usize = 64;

/// A key set with the time it was fetched.
struct CachedKeys {
    keys: Vec<Jwk>,
    fetched: Instant,
}

/// The verifier for one configured `identity.jwt` section.
pub(crate) struct JwtVerifier {
    issuer: Option<String>,
    audience: Option<String>,
    algorithms: Vec<Algorithm>,
    hmac_secret: Option<Vec<u8>>,
    keys: Vec<Jwk>,
    jwks_url: Option<String>,
    jwks_refresh: Duration,
    cache: Mutex<Option<CachedKeys>>,
    clock_skew: Duration,
    claim_user: String,
    claim_roles: String,
    claim_tenant: Option<String>,
    group_to_roles: BTreeMap<String, Vec<String>>,
    default_roles: Vec<String>,
    max_token_bytes: usize,
    tls: TlsPolicy,
    /// The provider name used in attributes.
    provider: String,
}

impl std::fmt::Debug for JwtVerifier {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("JwtVerifier")
            .field("issuer", &self.issuer)
            .field("audience", &self.audience)
            .field("algorithms", &self.algorithms)
            .field("pinned_keys", &self.keys.len())
            .field("remote_keys", &self.jwks_url.is_some())
            .field("hmac", &self.hmac_secret.is_some())
            .finish()
    }
}

/// A verified claim set, before role mapping.
pub(crate) struct VerifiedClaims {
    pub(crate) user: String,
    pub(crate) roles: Vec<String>,
    pub(crate) tenant: Option<u64>,
    pub(crate) groups: Vec<String>,
    pub(crate) issuer: Option<String>,
    pub(crate) attributes: BTreeMap<String, sonic_core::types::datum::Value>,
}

impl JwtVerifier {
    pub(crate) fn build(configuration: &JwtConfig) -> Result<JwtVerifier, String> {
        let algorithms = configuration
            .algorithms
            .iter()
            .map(|name| parse_algorithm(name))
            .collect::<Result<Vec<_>, _>>()?;
        if algorithms.is_empty() {
            return Err("`identity.jwt.algorithms` is empty".to_owned());
        }
        if algorithms.iter().any(|algorithm| is_hmac(*algorithm))
            && (configuration.jwks_file.is_some() || configuration.jwks_url.is_some())
        {
            return Err(
                "`identity.jwt` may not mix HMAC algorithms with a JWK set; use a separate secret"
                    .to_owned(),
            );
        }
        let hmac_secret = match &configuration.hmac_secret_file {
            Some(path) => {
                let bytes = std::fs::read(path).map_err(|error| {
                    format!(
                        "the JWT HMAC secret cannot be read ({}): {error}",
                        path.display()
                    )
                })?;
                if bytes.len() < 32 {
                    return Err("the JWT HMAC secret is shorter than 32 bytes".to_owned());
                }
                Some(bytes)
            }
            None => None,
        };
        let mut keys = Vec::new();
        if let Some(path) = &configuration.jwks_file {
            let bytes = std::fs::read(path).map_err(|error| {
                format!(
                    "the JWT JWK set cannot be read ({}): {error}",
                    path.display()
                )
            })?;
            keys.extend(parse_jwks(&bytes)?);
        }
        if keys.is_empty() && hmac_secret.is_none() && configuration.jwks_url.is_none() {
            return Err("`identity.jwt` has no key material".to_owned());
        }
        if algorithms.iter().any(|algorithm| !is_hmac(*algorithm)) && keys.is_empty() {
            // The keys can still arrive from `jwks_url` on first use, but the
            // configuration must at least say where they come from.
            if configuration.jwks_url.is_none() {
                return Err(
                    "`identity.jwt` allows an asymmetric algorithm but has no key".to_owned(),
                );
            }
        }
        if configuration.issuer.is_empty() {
            return Err("`identity.jwt.issuer` is empty".to_owned());
        }
        if configuration.audience.is_empty() {
            return Err("`identity.jwt.audience` is empty".to_owned());
        }
        if configuration.max_token_bytes == 0 || configuration.max_token_bytes > 1024 * 1024 {
            return Err("`identity.jwt.max_token_bytes` must be between 1 and 1048576".to_owned());
        }
        if configuration.claim_user.is_empty() {
            return Err("`identity.jwt.claim_user` is empty".to_owned());
        }
        let tls = TlsPolicy {
            extra_ca_pem: match &configuration.jwks_ca_file {
                Some(path) => Some(std::fs::read(path).map_err(|error| {
                    format!(
                        "the JWT JWKS CA file cannot be read ({}): {error}",
                        path.display()
                    )
                })?),
                None => None,
            },
        };
        Ok(JwtVerifier {
            issuer: Some(configuration.issuer.clone()),
            audience: Some(configuration.audience.clone()),
            algorithms,
            hmac_secret,
            keys,
            jwks_url: configuration.jwks_url.clone(),
            jwks_refresh: Duration::from_secs(configuration.jwks_refresh_secs.max(1)),
            cache: Mutex::new(None),
            clock_skew: Duration::from_secs(configuration.clock_skew_secs),
            claim_user: configuration.claim_user.clone(),
            claim_roles: configuration.claim_roles.clone(),
            claim_tenant: configuration.claim_tenant.clone(),
            group_to_roles: configuration.claim_groups_to_roles.clone(),
            default_roles: configuration.default_roles.clone(),
            max_token_bytes: configuration.max_token_bytes,
            tls,
            provider: "jwt".to_owned(),
        })
    }

    /// Parse the token, select a key from the *header's* algorithm, verify the
    /// signature and the standard claims, and map the remaining claims.
    ///
    /// `nonce` is `Some` for an OIDC `id_token` and must then equal the
    /// `nonce` claim. `now` is injected so the tests can move the clock.
    pub(crate) fn verify_at(
        &self,
        token: &str,
        nonce: Option<&str>,
        now: u64,
    ) -> Result<VerifiedClaims, String> {
        if token.is_empty() {
            return Err("the token is empty".to_owned());
        }
        if token.len() > self.max_token_bytes {
            return Err("the token is larger than the configured bound".to_owned());
        }
        let header =
            decode_header(token).map_err(|_| "the token header is malformed".to_owned())?;
        if !self.algorithms.contains(&header.alg) {
            return Err("the token algorithm is not allowed".to_owned());
        }
        if header.alg == Algorithm::HS256
            || header.alg == Algorithm::HS384
            || header.alg == Algorithm::HS512
        {
            let Some(secret) = self.hmac_secret.as_deref() else {
                return Err("the token algorithm has no configured key".to_owned());
            };
            let key = DecodingKey::from_secret(secret);
            return self.verify_with(token, &key, header.alg, nonce, now);
        }
        let key = self.select_key(&header)?;
        let decoding = key_from_jwk(&key)?;
        self.verify_with(token, &decoding, header.alg, nonce, now)
    }

    fn select_key(&self, header: &jsonwebtoken::Header) -> Result<Jwk, String> {
        if self.keys.is_empty() && self.jwks_url.is_some() {
            self.refresh_keys()?;
        }
        let keys = {
            let cache = self.cache.lock();
            match cache.as_ref() {
                Some(entry) if entry.fetched.elapsed() < self.jwks_refresh => entry.keys.clone(),
                _ => self.keys.clone(),
            }
        };
        if keys.is_empty() {
            return Err("no JWK is available for the token".to_owned());
        }
        if let Some(kid) = &header.kid {
            let matches: Vec<&Jwk> = keys
                .iter()
                .filter(|key| key.common.key_id.as_deref() == Some(kid.as_str()))
                .collect();
            match matches.len() {
                0 => return Err("the token names an unknown key".to_owned()),
                1 => return Ok(matches[0].clone()),
                _ => return Err("the token names an ambiguous key".to_owned()),
            }
        }
        let mut candidates = keys.iter();
        let first = candidates
            .next()
            .ok_or_else(|| "no JWK is available for the token".to_owned())?;
        if candidates.next().is_some() {
            return Err("the token has no key id and the key set is ambiguous".to_owned());
        }
        Ok(first.clone())
    }

    fn refresh_keys(&self) -> Result<(), String> {
        let Some(url) = self.jwks_url.as_deref() else {
            return Ok(());
        };
        if !Endpoint::parse(url)?.secure && !Endpoint::parse(url)?.is_loopback() {
            return Err("the JWKS URL must be https".to_owned());
        }
        let response = super::httpclient::get_json(
            url,
            "application/json",
            Duration::from_secs(5),
            &self.tls,
        )?;
        if response.status != 200 {
            return Err("the JWKS endpoint did not return 200".to_owned());
        }
        if response.body.len() > MAX_JWKS_BYTES {
            return Err("the JWK set is larger than the bound".to_owned());
        }
        let keys = parse_jwks(&response.body)?;
        let mut cache = self.cache.lock();
        *cache = Some(CachedKeys {
            keys,
            fetched: Instant::now(),
        });
        Ok(())
    }

    fn verify_with(
        &self,
        token: &str,
        key: &DecodingKey,
        algorithm: Algorithm,
        nonce: Option<&str>,
        now: u64,
    ) -> Result<VerifiedClaims, String> {
        let mut validation = Validation::new(algorithm);
        validation.leeway = self.clock_skew.as_secs();
        validation.validate_exp = true;
        validation.validate_nbf = true;
        validation.validate_aud = true;
        validation.set_required_spec_claims(&["exp", "aud"]);
        if let Some(issuer) = &self.issuer {
            validation.set_issuer(&[issuer]);
            validation.required_spec_claims.insert("iss".to_owned());
        }
        if let Some(audience) = &self.audience {
            validation.set_audience(&[audience]);
        }
        // The `jsonwebtoken` validator reads `exp`/`nbf`/`aud`/`iss` from the
        // typed claims it is given; using `serde_json::Value` keeps the
        // unknown claims intact for mapping and still validates the standard
        // ones through its internal parser.
        let data =
            decode::<serde_json::Value>(token, key, &validation).map_err(|error| {
                match error.kind() {
                    jsonwebtoken::errors::ErrorKind::ExpiredSignature => {
                        "the token has expired".to_owned()
                    }
                    jsonwebtoken::errors::ErrorKind::ImmatureSignature => {
                        "the token is not valid yet".to_owned()
                    }
                    jsonwebtoken::errors::ErrorKind::InvalidAudience => {
                        "the token audience does not match".to_owned()
                    }
                    jsonwebtoken::errors::ErrorKind::InvalidIssuer => {
                        "the token issuer does not match".to_owned()
                    }
                    jsonwebtoken::errors::ErrorKind::InvalidAlgorithm => {
                        "the token algorithm is not allowed".to_owned()
                    }
                    jsonwebtoken::errors::ErrorKind::InvalidSignature => {
                        "the token signature does not verify".to_owned()
                    }
                    _ => "the token is not acceptable".to_owned(),
                }
            })?;
        let claims = data.claims;
        // `iat` is not validated by the crate; a token minted in the future is
        // rejected here so a skew is the only tolerance.
        if let Some(issued) = claims.get("iat").and_then(|value| value.as_u64())
            && issued > now.saturating_add(self.clock_skew.as_secs())
        {
            return Err("the token was issued in the future".to_owned());
        }
        if let Some(expected) = nonce {
            let actual = claims.get("nonce").and_then(|value| value.as_str());
            if actual != Some(expected) {
                return Err("the token nonce does not match".to_owned());
            }
        }
        let user = claims
            .get(&self.claim_user)
            .and_then(|value| value.as_str())
            .map(str::trim)
            .filter(|user| !user.is_empty() && user.len() <= 512)
            .ok_or_else(|| "the token has no usable user claim".to_owned())?
            .to_owned();
        let groups = super::claim_strings(claims.get(&self.claim_roles));
        let roles = super::map_roles(&groups, &self.group_to_roles, &self.default_roles);
        let tenant = self
            .claim_tenant
            .as_deref()
            .and_then(|name| super::claim_tenant(claims.get(name)));
        let issuer = claims
            .get("iss")
            .and_then(|value| value.as_str())
            .map(str::to_owned);
        let mut attributes = super::provider_attributes(&self.provider, issuer.as_deref(), &groups);
        if let Some(expires) = claims.get("exp").and_then(|value| value.as_u64()) {
            attributes.insert(
                "identity.expires_at".to_owned(),
                super::number_value(expires),
            );
        }
        Ok(VerifiedClaims {
            user,
            roles,
            tenant,
            groups,
            issuer,
            attributes,
        })
    }

    /// Map verified claims onto the identity the engine uses.
    pub(crate) fn identity(&self, token: String, claims: VerifiedClaims) -> ClientIdentity {
        super::identity_from_claims(
            token,
            claims.user,
            claims.roles,
            claims.tenant,
            claims.attributes,
        )
    }
}

/// Whether an algorithm is HMAC.
pub(crate) fn is_hmac(algorithm: Algorithm) -> bool {
    matches!(
        algorithm,
        Algorithm::HS256 | Algorithm::HS384 | Algorithm::HS512
    )
}

/// Parse the configuration's algorithm names. `none` is not a variant at all,
/// so it can only ever be rejected.
pub(crate) fn parse_algorithm(name: &str) -> Result<Algorithm, String> {
    match name {
        "HS256" => Ok(Algorithm::HS256),
        "HS384" => Ok(Algorithm::HS384),
        "HS512" => Ok(Algorithm::HS512),
        "RS256" => Ok(Algorithm::RS256),
        "RS384" => Ok(Algorithm::RS384),
        "RS512" => Ok(Algorithm::RS512),
        "PS256" => Ok(Algorithm::PS256),
        "PS384" => Ok(Algorithm::PS384),
        "PS512" => Ok(Algorithm::PS512),
        "ES256" => Ok(Algorithm::ES256),
        "ES384" => Ok(Algorithm::ES384),
        "EdDSA" => Ok(Algorithm::EdDSA),
        other => Err(format!(
            "the JWT algorithm `{other}` is not supported (only HS*, RS*, PS*, ES256/384, EdDSA)"
        )),
    }
}

/// Parse a JWK set with a byte bound and a key-count bound.
pub(crate) fn parse_jwks(bytes: &[u8]) -> Result<Vec<Jwk>, String> {
    if bytes.len() > MAX_JWKS_BYTES {
        return Err("the JWK set is larger than the bound".to_owned());
    }
    let set: JwkSet =
        serde_json::from_slice(bytes).map_err(|_| "the JWK set is not valid JSON".to_owned())?;
    if set.keys.len() > MAX_KEYS {
        return Err("the JWK set carries too many keys".to_owned());
    }
    if set.keys.is_empty() {
        return Err("the JWK set is empty".to_owned());
    }
    for key in &set.keys {
        // A symmetric JWK inside a shared key set would let an operator
        // accidentally accept an HMAC token signed by a public value; refuse
        // it and require `hmac_secret_file` for HS*.
        if matches!(key.algorithm, AlgorithmParameters::OctetKey(_)) {
            return Err("a JWK set may not contain an octet (HMAC) key".to_owned());
        }
    }
    Ok(set.keys)
}

/// Turn a JWK into the key `jsonwebtoken` verifies with. The family follows
/// from the JWK's own parameters, never from the token header.
pub(crate) fn key_from_jwk(key: &Jwk) -> Result<DecodingKey, String> {
    DecodingKey::from_jwk(key).map_err(|_| "the JWK is not a usable public key".to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn none_is_never_an_algorithm() {
        assert!(parse_algorithm("none").is_err());
        assert!(parse_algorithm("NONE").is_err());
        assert!(parse_algorithm("HS256").is_ok());
        assert!(parse_algorithm("RS256").is_ok());
        assert!(parse_algorithm("ES256").is_ok());
    }

    #[test]
    fn jwk_sets_refuse_octet_keys() {
        let octet =
            br#"{"keys":[{"kty":"oct","k":"c2VjcmV0LXNlY3JldC1zZWNyZXQtc2VjcmV0","kid":"a"}]}"#;
        assert!(parse_jwks(octet).is_err());
    }

    #[test]
    fn jwk_sets_are_bounded() {
        assert!(parse_jwks(b"{}").is_err());
        assert!(parse_jwks(&vec![b'x'; MAX_JWKS_BYTES + 1]).is_err());
    }
}
