//! OpenID Connect authorization-code login with PKCE.
//!
//! The flow is:
//!
//! 1. `GET /v1/auth/{name}/login` mints a `state`, a `nonce`, and a PKCE
//!    verifier, stores them for `state_ttl_secs`, and redirects the browser to
//!    the IdP with `response_type=code`, `state`, `nonce`, and
//!    `code_challenge_method=S256`.
//! 2. The IdP redirects back to `redirect_url` with `code` and `state`.
//! 3. `GET /v1/auth/{name}/callback` consumes the state (single use), exchanges
//!    the code at the token endpoint over TLS with the verifier, verifies the
//!    returned `id_token` as a JWT against the provider's JWKS, checks the
//!    `nonce`, and mints a SonicDB session token.
//!
//! Nothing in the flow trusts the browser beyond the opaque state value: the
//! code is only useful with the verifier that was never sent to the browser
//! path in the clear (only its SHA-256 challenge was), and the `id_token`'s
//! signature, issuer, audience, and nonce are all checked.

use std::collections::BTreeMap;
use std::time::Duration;

use parking_lot::Mutex;

use super::httpclient::{self, Endpoint, TlsPolicy};
use super::jwt::JwtVerifier;
use super::mint::TokenSigner;
use super::provider_attributes;
use crate::{JwtConfig, OidcConfig};

/// The longest `id_token` an OIDC provider may return.
const MAX_ID_TOKEN_BYTES: usize = 64 * 1024;
/// The number of outstanding login states.
const MAX_PENDING_STATES: usize = 10_000;

/// The OIDC providers.
pub(crate) struct OidcRuntime {
    providers: Vec<OidcProvider>,
}

impl std::fmt::Debug for OidcRuntime {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OidcRuntime")
            .field(
                "providers",
                &self
                    .providers
                    .iter()
                    .map(|provider| provider.name.as_str())
                    .collect::<Vec<_>>(),
            )
            .finish()
    }
}

/// One provider and the state it holds.
pub(crate) struct OidcProvider {
    pub(crate) name: String,
    issuer: String,
    client_id: String,
    client_secret: Option<String>,
    redirect_url: String,
    scopes: Vec<String>,
    authorization_endpoint: String,
    token_endpoint: String,
    claim_user: String,
    pkce: bool,
    /// Outstanding logins, keyed by the opaque `state` value. One map serves
    /// as both the single-use marker and the TTL store, so a state cannot be
    /// consumed twice.
    pending: Mutex<BTreeMap<String, PendingState>>,
    ttl: Duration,
    verifier: JwtVerifier,
    signer: std::sync::Arc<TokenSigner>,
    tls: TlsPolicy,
}

impl std::fmt::Debug for OidcProvider {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OidcProvider")
            .field("name", &self.name)
            .field("issuer", &self.issuer)
            .field("client_id", &self.client_id)
            .field("client_secret", &self.client_secret.is_some())
            .field("pkce", &self.pkce)
            .finish()
    }
}

/// A login attempt, waiting for the IdP to redirect back.
struct PendingState {
    nonce: String,
    verifier: Option<String>,
    started: std::time::Instant,
}

/// The result of a successful callback.
pub(crate) struct SsoSession {
    pub(crate) token: String,
    pub(crate) user: String,
    pub(crate) expires_in: u64,
}

impl OidcRuntime {
    pub(crate) fn build(
        configurations: &[OidcConfig],
        signer: std::sync::Arc<TokenSigner>,
    ) -> Result<OidcRuntime, String> {
        let mut providers = Vec::with_capacity(configurations.len());
        for configuration in configurations {
            providers.push(OidcProvider::build(configuration, &signer)?);
        }
        Ok(OidcRuntime { providers })
    }

    pub(crate) fn provider(&self, name: &str) -> Option<&OidcProvider> {
        self.providers.iter().find(|provider| provider.name == name)
    }
}

impl OidcProvider {
    fn build(
        configuration: &OidcConfig,
        signer: &std::sync::Arc<TokenSigner>,
    ) -> Result<OidcProvider, String> {
        if configuration.name.is_empty() {
            return Err("an OIDC provider has no name".to_owned());
        }
        if configuration.client_id.is_empty() {
            return Err(format!(
                "the OIDC provider `{}` has no client id",
                configuration.name
            ));
        }
        let redirect = Endpoint::parse(&configuration.redirect_url).map_err(|error| {
            format!(
                "the OIDC provider `{}` redirect URL is not absolute: {error}",
                configuration.name
            )
        })?;
        if !redirect.secure && !redirect.is_loopback() {
            return Err(format!(
                "the OIDC provider `{}` redirect URL must be https",
                configuration.name
            ));
        }
        let issuer = configuration.issuer.trim_end_matches('/').to_owned();
        if issuer.is_empty() {
            return Err(format!(
                "the OIDC provider `{}` has no issuer",
                configuration.name
            ));
        }
        if Endpoint::parse(&issuer).is_err() {
            return Err(format!(
                "the OIDC provider `{}` issuer is not an absolute URL",
                configuration.name
            ));
        }
        let ca_pem = match &configuration.ca_file {
            Some(path) => Some(std::fs::read(path).map_err(|error| {
                format!(
                    "the OIDC CA file cannot be read ({}): {error}",
                    path.display()
                )
            })?),
            None => None,
        };
        let tls = TlsPolicy {
            extra_ca_pem: ca_pem.clone(),
        };
        let client_secret = match &configuration.client_secret_file {
            Some(path) => {
                let bytes = std::fs::read(path).map_err(|error| {
                    format!(
                        "the OIDC client secret cannot be read ({}): {error}",
                        path.display()
                    )
                })?;
                let text = String::from_utf8(bytes)
                    .map_err(|_| "an OIDC client secret is not UTF-8".to_owned())?;
                Some(text.trim_end_matches(['\r', '\n']).to_owned())
            }
            None => None,
        };
        let discovered = if configuration.authorization_endpoint.is_none()
            || configuration.token_endpoint.is_none()
            || configuration.jwks_uri.is_none()
        {
            Some(discover(&issuer, &tls)?)
        } else {
            None
        };
        let authorization_endpoint = configuration
            .authorization_endpoint
            .clone()
            .or_else(|| {
                discovered
                    .as_ref()
                    .map(|value| value.authorization_endpoint.clone())
            })
            .ok_or_else(|| {
                format!(
                    "the OIDC provider `{}` has no authorization endpoint",
                    configuration.name
                )
            })?;
        let token_endpoint = configuration
            .token_endpoint
            .clone()
            .or_else(|| {
                discovered
                    .as_ref()
                    .map(|value| value.token_endpoint.clone())
            })
            .ok_or_else(|| {
                format!(
                    "the OIDC provider `{}` has no token endpoint",
                    configuration.name
                )
            })?;
        let jwks_uri = configuration
            .jwks_uri
            .clone()
            .or_else(|| discovered.as_ref().map(|value| value.jwks_uri.clone()))
            .ok_or_else(|| format!("the OIDC provider `{}` has no JWKS URI", configuration.name))?;
        for (label, url) in [
            ("authorization endpoint", &authorization_endpoint),
            ("token endpoint", &token_endpoint),
            ("JWKS URI", &jwks_uri),
        ] {
            let endpoint = Endpoint::parse(url).map_err(|error| {
                format!(
                    "the OIDC provider `{}` {label} is not absolute: {error}",
                    configuration.name
                )
            })?;
            if !endpoint.secure && !endpoint.is_loopback() {
                return Err(format!(
                    "the OIDC provider `{}` {label} must be https",
                    configuration.name
                ));
            }
            if label != "authorization endpoint" && !endpoint.secure && !endpoint.is_loopback() {
                return Err(format!(
                    "the OIDC provider `{}` {label} must be https",
                    configuration.name
                ));
            }
        }
        // The `id_token` verifier is the same code path as a bearer JWT; the
        // only difference is the pinned key set and the claim names.
        let verifier = JwtVerifier::build(&JwtConfig {
            issuer: issuer.clone(),
            audience: configuration.client_id.clone(),
            algorithms: vec!["RS256".to_owned(), "ES256".to_owned(), "RS384".to_owned()],
            hmac_secret_file: None,
            jwks_file: None,
            jwks_url: Some(jwks_uri),
            jwks_ca_file: configuration.ca_file.clone(),
            jwks_refresh_secs: 300,
            clock_skew_secs: 60,
            claim_user: configuration.claim_user.clone(),
            claim_roles: configuration.claim_roles.clone(),
            claim_tenant: configuration.claim_tenant.clone(),
            claim_groups_to_roles: configuration.claim_groups_to_roles.clone(),
            default_roles: configuration.default_roles.clone(),
            max_token_bytes: MAX_ID_TOKEN_BYTES,
        })?;
        let state_ttl = Duration::from_secs(configuration.state_ttl_secs.max(1));
        if state_ttl > Duration::from_secs(3600) {
            return Err(format!(
                "the OIDC provider `{}` state_ttl_secs exceeds one hour",
                configuration.name
            ));
        }
        Ok(OidcProvider {
            name: configuration.name.clone(),
            issuer,
            client_id: configuration.client_id.clone(),
            client_secret,
            redirect_url: configuration.redirect_url.clone(),
            scopes: configuration.scopes.clone(),
            authorization_endpoint,
            token_endpoint,
            claim_user: configuration.claim_user.clone(),
            pkce: configuration.pkce,
            pending: Mutex::new(BTreeMap::new()),
            ttl: state_ttl,
            verifier,
            signer: std::sync::Arc::clone(signer),
            tls,
        })
    }

    /// Step one: build the redirect and remember the state.
    ///
    /// The returned URL is the only thing the caller sends to the browser; the
    /// nonce and the PKCE verifier never leave the server.
    pub(crate) fn begin_login(&self) -> Result<String, String> {
        let state = random_urlsafe(32)?;
        let nonce = random_urlsafe(32)?;
        let verifier = if self.pkce {
            Some(random_urlsafe(48)?)
        } else {
            None
        };
        if !self.reserve_state(
            state.clone(),
            PendingState {
                nonce: nonce.clone(),
                verifier: verifier.clone(),
                started: std::time::Instant::now(),
            },
        ) {
            return Err("a login state cannot be allocated".to_owned());
        }
        let mut url = self.authorization_endpoint.clone();
        url.push(if url.contains('?') { '&' } else { '?' });
        let scope = self.scopes.join(" ");
        let mut parameters: Vec<(&str, String)> = vec![
            ("response_type", "code".to_owned()),
            ("client_id", self.client_id.clone()),
            ("redirect_uri", self.redirect_url.clone()),
            ("scope", scope),
            ("state", state),
            ("nonce", nonce),
        ];
        if let Some(verifier) = &verifier {
            parameters.push(("code_challenge", pkce_challenge(verifier)));
            parameters.push(("code_challenge_method", "S256".to_owned()));
        }
        let encoded = parameters
            .into_iter()
            .map(|(name, value)| {
                format!(
                    "{}={}",
                    httpclient::percent_encode(name),
                    httpclient::percent_encode(&value)
                )
            })
            .collect::<Vec<_>>()
            .join("&");
        url.push_str(&encoded);
        Ok(url)
    }

    /// Step two: consume a state and exchange the code.
    pub(crate) fn finish_login(&self, code: &str, state: &str) -> Result<SsoSession, String> {
        if code.is_empty() || state.is_empty() {
            return Err("the callback has no code or state".to_owned());
        }
        if code.len() > 8192 || state.len() > 512 {
            return Err("the callback parameters are too large".to_owned());
        }
        let Some(pending) = self.consume_state(state) else {
            return Err("the callback state is unknown or already used".to_owned());
        };
        if pending.started.elapsed() >= self.ttl {
            return Err("the callback state has expired".to_owned());
        }
        let mut form = format!(
            "grant_type=authorization_code&code={}&redirect_uri={}&client_id={}",
            httpclient::percent_encode(code),
            httpclient::percent_encode(&self.redirect_url),
            httpclient::percent_encode(&self.client_id)
        );
        if let Some(verifier) = &pending.verifier {
            form.push_str("&code_verifier=");
            form.push_str(&httpclient::percent_encode(verifier));
        }
        if let Some(secret) = &self.client_secret {
            form.push_str("&client_secret=");
            form.push_str(&httpclient::percent_encode(secret));
        }
        let response = httpclient::post_form(
            &self.token_endpoint,
            form.as_bytes(),
            Duration::from_secs(10),
            &self.tls,
        )?;
        if response.status != 200 {
            return Err("the token endpoint refused the code".to_owned());
        }
        let document = response.json()?;
        let id_token = document
            .get("id_token")
            .and_then(|value| value.as_str())
            .ok_or_else(|| "the token response has no id_token".to_owned())?;
        if id_token.len() > MAX_ID_TOKEN_BYTES {
            return Err("the id_token is larger than the bound".to_owned());
        }
        let claims = self
            .verifier
            .verify_at(id_token, Some(&pending.nonce), unix_now())?;
        if claims.issuer.as_deref() != Some(self.issuer.as_str()) {
            return Err("the id_token issuer does not match the provider".to_owned());
        }
        // The verifier already mapped the groups through this provider's own
        // map and default list, so nothing is re-derived from the token
        // endpoint's JSON body (which is not signed).
        let groups = claims.groups.clone();
        let roles = claims.roles.clone();
        let tenant = claims.tenant;
        let mut attributes =
            provider_attributes(&format!("oidc:{}", self.name), Some(&self.issuer), &groups);
        attributes.insert(
            "identity.claim".to_owned(),
            super::text_value(&self.claim_user),
        );
        let token = self.signer.mint(
            &claims.user,
            &roles,
            tenant,
            &attributes,
            &format!("oidc:{}", self.name),
        )?;
        Ok(SsoSession {
            token,
            user: claims.user,
            expires_in: self.signer.lifetime().as_secs(),
        })
    }

    /// Reserve a login state under the provider's bound.
    fn reserve_state(&self, state: String, pending: PendingState) -> bool {
        let now = std::time::Instant::now();
        let mut states = self.pending.lock();
        if states.len() >= MAX_PENDING_STATES {
            states.retain(|_, entry| now.duration_since(entry.started) < self.ttl);
            if states.len() >= MAX_PENDING_STATES {
                return false;
            }
        }
        if states.contains_key(&state) {
            return false;
        }
        states.insert(state, pending);
        true
    }

    /// Remove a login state, which is the single-use redemption.
    fn consume_state(&self, state: &str) -> Option<PendingState> {
        self.pending.lock().remove(state)
    }
}

/// Discovery document fields the server needs.
struct Discovered {
    authorization_endpoint: String,
    token_endpoint: String,
    jwks_uri: String,
}

fn discover(issuer: &str, tls: &TlsPolicy) -> Result<Discovered, String> {
    let url = format!(
        "{}/.well-known/openid-configuration",
        issuer.trim_end_matches('/')
    );
    let response = httpclient::get_json(&url, "application/json", Duration::from_secs(5), tls)?;
    if response.status != 200 {
        return Err("the OIDC discovery document is not available".to_owned());
    }
    let document = response.json()?;
    let claimed_issuer = document
        .get("issuer")
        .and_then(|value| value.as_str())
        .ok_or_else(|| "the discovery document has no issuer".to_owned())?;
    if claimed_issuer.trim_end_matches('/') != issuer.trim_end_matches('/') {
        return Err("the discovery document names a different issuer".to_owned());
    }
    let field = |name: &str| -> Result<String, String> {
        document
            .get(name)
            .and_then(|value| value.as_str())
            .map(str::to_owned)
            .ok_or_else(|| format!("the discovery document has no `{name}`"))
    };
    Ok(Discovered {
        authorization_endpoint: field("authorization_endpoint")?,
        token_endpoint: field("token_endpoint")?,
        jwks_uri: field("jwks_uri")?,
    })
}

/// RFC 7636 `S256`: `base64url(sha256(verifier))` without padding.
pub(crate) fn pkce_challenge(verifier: &str) -> String {
    use base64::Engine as _;
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(verifier.as_bytes());
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(digest)
}

fn random_urlsafe(bytes: usize) -> Result<String, String> {
    use base64::Engine as _;
    let mut buffer = vec![0u8; bytes];
    getrandom::getrandom(&mut buffer)
        .map_err(|error| format!("a login secret cannot be generated: {error}"))?;
    Ok(base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(buffer))
}

pub(crate) fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs())
        .unwrap_or(0)
}
