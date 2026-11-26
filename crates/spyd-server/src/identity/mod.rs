//! Federated identity: JWT, OIDC, SAML 2.0, LDAP, and Kerberos.
//!
//! Every transport funnels into [`crate::authenticate`] and
//! [`crate::authenticate_identity`], so a credential accepted here is
//! accepted everywhere. The module is deliberately split by provider:
//!
//! - [`jwt`] verifies bearer JWTs against a pinned secret or a JWK set and
//!   maps claims onto a [`ClientIdentity`].
//! - [`mint`] issues short-lived, signed, server-minted session tokens for the
//!   browser SSO flows (OIDC and SAML) and verifies them again on every
//!   request.
//! - [`oidc`] implements the authorization-code + PKCE login and callback.
//! - [`saml`] implements the SP side of SAML 2.0 Web Browser SSO.
//! - [`ldap`] binds against a directory and maps groups onto roles.
//! - [`kerberos`] accepts an AP-REQ from a keytab.
//!
//! # Safety rules that every provider follows
//!
//! - Fail closed: a malformed, expired, unsigned, or unverifiable credential
//!   is a denial, never a fallback to an unauthenticated path.
//! - A provider can only ever *narrow* what the configuration allows. Roles
//!   come from explicit, configured maps and default lists; a claim that names
//!   an unknown group grants nothing.
//! - No secret, token, assertion, or password is ever logged, echoed, or
//!   included in a `Debug` representation. Error strings are static or name a
//!   field, never a value.
//! - Every verifier is bounded in input size and time.

pub(crate) mod c14n;
pub(crate) mod httpclient;
pub(crate) mod jwt;
pub(crate) mod kerberos;
pub(crate) mod kerberos_crypto;

pub(crate) mod ldap;
pub(crate) mod mint;
pub(crate) mod oidc;
pub(crate) mod saml;

use std::collections::BTreeMap;
use std::sync::Arc;

use parking_lot::Mutex;
use spyd_core::types::datum::Value;

use crate::{ClientIdentity, ServerConfig};

/// Everything the identity providers need that is not configuration: the
/// long-lived signing key for minted tokens and the provider runtimes.
#[derive(Debug)]
pub(crate) struct IdentityState {
    pub(crate) token_signer: Option<Arc<mint::TokenSigner>>,
    pub(crate) oidc: Option<Arc<oidc::OidcRuntime>>,
    pub(crate) saml: Option<Arc<saml::SamlRuntime>>,
    pub(crate) ldap: Option<Arc<ldap::LdapRuntime>>,
    pub(crate) kerberos: Option<Arc<kerberos::KerberosRuntime>>,
    pub(crate) jwt: Option<Arc<jwt::JwtVerifier>>,
}

/// An empty identity state, used by tests and by a server with no provider.
impl Default for IdentityState {
    fn default() -> IdentityState {
        IdentityState {
            token_signer: None,
            oidc: None,
            saml: None,
            ldap: None,
            kerberos: None,
            jwt: None,
        }
    }
}

impl IdentityState {
    /// Build every provider runtime from the validated server configuration.
    ///
    /// A provider that is configured but cannot be initialised is an error:
    /// the server must not start in a state where a configured identity source
    /// silently does nothing.
    pub(crate) fn build(configuration: &ServerConfig) -> Result<IdentityState, String> {
        let identity = &configuration.identity;
        let jwt = match identity.jwt.as_ref() {
            Some(jwt) => Some(Arc::new(jwt::JwtVerifier::build(jwt)?)),
            None => None,
        };
        let token_signer = match identity.minted.as_ref() {
            Some(minted) => Some(Arc::new(mint::TokenSigner::build(minted)?)),
            None => None,
        };
        let oidc = if identity.oidc.is_empty() {
            None
        } else {
            let signer = token_signer.clone().ok_or_else(|| {
                "an OIDC provider needs the `identity.minted` section to issue sessions".to_owned()
            })?;
            Some(Arc::new(oidc::OidcRuntime::build(&identity.oidc, signer)?))
        };
        let saml = if identity.saml.is_empty() {
            None
        } else {
            let signer = token_signer.clone().ok_or_else(|| {
                "a SAML provider needs the `identity.minted` section to issue sessions".to_owned()
            })?;
            Some(Arc::new(saml::SamlRuntime::build(&identity.saml, signer)?))
        };
        let ldap = if identity.ldap.is_empty() {
            None
        } else {
            Some(Arc::new(ldap::LdapRuntime::build(&identity.ldap)?))
        };
        let kerberos = if identity.kerberos.is_empty() {
            None
        } else {
            Some(Arc::new(kerberos::KerberosRuntime::build(
                &identity.kerberos,
            )?))
        };
        let token_signer = match token_signer {
            Some(signer) => Some(signer),
            None => Some(Arc::new(mint::TokenSigner::ephemeral(&identity.realm)?)),
        };
        Ok(IdentityState {
            token_signer,
            oidc,
            saml,
            ldap,
            kerberos,
            jwt,
        })
    }

    /// Revoke a server-minted session token, returning whether it was valid and revoked.
    pub(crate) fn revoke_session(&self, token: &str) -> bool {
        self.token_signer
            .as_ref()
            .is_some_and(|signer| signer.revoke(token))
    }

    /// The provider names a browser SSO login may name. Sorted and unique.
    pub(crate) fn sso_provider(&self, name: &str) -> Option<SsoProvider<'_>> {
        if let Some(oidc) = &self.oidc
            && let Some(provider) = oidc.provider(name)
        {
            return Some(SsoProvider::Oidc(provider));
        }
        if let Some(saml) = &self.saml
            && let Some(provider) = saml.provider(name)
        {
            return Some(SsoProvider::Saml(provider));
        }
        None
    }
}

pub(crate) enum SsoProvider<'a> {
    Oidc(&'a oidc::OidcProvider),
    Saml(&'a saml::SamlProvider),
}

/// What a login route should send back to the browser.
pub(crate) enum LoginResponse {
    /// A 302 with this `Location`.
    Redirect(String),
    /// An HTML page that posts itself to the IdP.
    AutoPost(String),
}

/// A completed browser login.
pub(crate) struct BrowserSession {
    pub(crate) token: String,
    pub(crate) user: String,
    pub(crate) expires_in: u64,
}

impl SsoProvider<'_> {
    /// Start a login and return what to send the browser.
    pub(crate) fn begin(&self) -> Result<LoginResponse, String> {
        match self {
            SsoProvider::Oidc(provider) => Ok(LoginResponse::Redirect(provider.begin_login()?)),
            SsoProvider::Saml(provider) => {
                let (html, _id) = provider.begin_login()?;
                Ok(LoginResponse::AutoPost(html))
            }
        }
    }

    /// Finish a login from the callback parameters.
    pub(crate) fn finish(&self, parameters: &[(String, String)]) -> Result<BrowserSession, String> {
        let parameter = |name: &str| -> Option<&str> {
            parameters
                .iter()
                .find(|(key, _)| key == name)
                .map(|(_, value)| value.as_str())
        };
        match self {
            SsoProvider::Oidc(provider) => {
                if let Some(error) = parameter("error") {
                    // Never echo the IdP's error text: it can contain the code.
                    let _ = error;
                    return Err("the identity provider refused the login".to_owned());
                }
                let code =
                    parameter("code").ok_or_else(|| "the callback has no code".to_owned())?;
                let state =
                    parameter("state").ok_or_else(|| "the callback has no state".to_owned())?;
                let session = provider.finish_login(code, state)?;
                Ok(BrowserSession {
                    token: session.token,
                    user: session.user,
                    expires_in: session.expires_in,
                })
            }
            SsoProvider::Saml(provider) => {
                let response = parameter("SAMLResponse")
                    .ok_or_else(|| "the callback has no SAMLResponse".to_owned())?;
                let session = provider.finish_login(response, parameter("RelayState"))?;
                Ok(BrowserSession {
                    token: session.token,
                    user: session.user,
                    expires_in: session.expires_in,
                })
            }
        }
    }
}

/// Escape a value for an RFC 4515 filter assertion. Exposed so a test — and a
/// deployment's own tooling — can prove the escaping rather than trusting it.
pub fn escape_ldap_filter(value: &str) -> String {
    ldap::escape_filter(value)
}

/// Mint a token outside a browser flow.
///
/// A test uses this to produce a token from a *different* deployment, which is
/// the only way to prove that a foreign signature is refused rather than
/// accepted because of a shared static secret.
pub fn mint_token_for_test(
    configuration: &crate::MintedConfig,
    user: &str,
    roles: &[String],
) -> Result<String, String> {
    mint::TokenSigner::build(configuration)?.mint_for_test(user, roles, None, "test")
}

/// Canonicalize an XML fragment exactly as the SAML verifier does. Exposed so a
/// test can compare the verifier's c14n against an independent implementation,
/// which is the only way to tell a canonicalization bug from a bad signature.
pub fn canonicalize_for_test(xml: &str) -> String {
    match c14n::parse(xml.as_bytes(), 1 << 20) {
        Ok(root) => c14n::canonicalize_document(&root),
        Err(error) => format!("<parse error: {error}>"),
    }
}

/// Map directory or IdP groups onto engine roles through an explicit map plus
/// defaults. A group that is absent from the map grants nothing.
pub fn map_identity_roles(
    groups: &[String],
    group_to_roles: &BTreeMap<String, Vec<String>>,
    default_roles: &[String],
) -> Vec<String> {
    map_roles(groups, group_to_roles, default_roles)
}

/// Map a claim value (a string or an array of strings) onto roles through an
/// explicit group map plus the configured defaults.
///
/// A claim value that names no configured group adds no role. The mapping is a
/// pure function of configuration and claims, so a token cannot widen it.
pub(crate) fn map_roles(
    groups: &[String],
    group_to_roles: &BTreeMap<String, Vec<String>>,
    default_roles: &[String],
) -> Vec<String> {
    let mut roles = default_roles.to_vec();
    for group in groups {
        if let Some(mapped) = group_to_roles.get(group) {
            roles.extend(mapped.iter().cloned());
        }
    }
    roles.sort();
    roles.dedup();
    roles
}

/// Turn a JSON claim value into the list of strings it contains. Numbers and
/// booleans are accepted as their decimal form, because directories and IdPs
/// disagree about the type of a tenant or group identifier.
pub(crate) fn claim_strings(value: Option<&serde_json::Value>) -> Vec<String> {
    match value {
        Some(serde_json::Value::String(text)) => vec![text.clone()],
        Some(serde_json::Value::Array(items)) => items
            .iter()
            .filter_map(|item| match item {
                serde_json::Value::String(text) => Some(text.clone()),
                serde_json::Value::Number(number) => Some(number.to_string()),
                _ => None,
            })
            .collect(),
        Some(serde_json::Value::Number(number)) => vec![number.to_string()],
        _ => Vec::new(),
    }
}

/// A tenant claim, which must be a non-negative integer.
pub(crate) fn claim_tenant(value: Option<&serde_json::Value>) -> Option<u64> {
    match value? {
        serde_json::Value::Number(number) => number.as_u64(),
        serde_json::Value::String(text) => text.parse().ok(),
        _ => None,
    }
}

/// A string [`Value`], which is how every identity attribute is carried.
pub(crate) fn text_value(text: &str) -> Value {
    Value::String(std::sync::Arc::from(text))
}

/// A `u64` [`Value`].
pub(crate) fn number_value(number: u64) -> Value {
    Value::U64(number)
}

/// Build the attributes an externally authenticated identity carries into the
/// engine, so a row policy can key on the issuer or the provider.
pub(crate) fn provider_attributes(
    provider: &str,
    issuer: Option<&str>,
    groups: &[String],
) -> BTreeMap<String, Value> {
    let mut attributes = BTreeMap::new();
    attributes.insert("identity.provider".to_owned(), text_value(provider));
    if let Some(issuer) = issuer {
        attributes.insert("identity.issuer".to_owned(), text_value(issuer));
    }
    if !groups.is_empty() {
        attributes.insert("identity.groups".to_owned(), text_value(&groups.join(",")));
    }
    attributes
}

/// A bounded in-memory cache of one-use identifiers, used for the OIDC state,
/// the SAML request id, and the assertion replay cache.
///
/// The two operations that matter are `reserve` (insert a fresh identifier and
/// report whether it was free) and `consume` (remove an identifier and report
/// whether it was live). `consume` is a single locked remove, so two threads
/// cannot both redeem the same id.
pub(crate) struct OneUseCache {
    entries: Mutex<BTreeMap<String, std::time::Instant>>,
    capacity: usize,
    ttl: std::time::Duration,
}

impl OneUseCache {
    pub(crate) fn new(capacity: usize, ttl: std::time::Duration) -> OneUseCache {
        OneUseCache {
            entries: Mutex::new(BTreeMap::new()),
            capacity: capacity.max(1),
            ttl,
        }
    }

    fn prune(
        entries: &mut BTreeMap<String, std::time::Instant>,
        now: std::time::Instant,
        ttl: std::time::Duration,
    ) {
        entries.retain(|_, inserted| now.duration_since(*inserted) < ttl);
    }

    /// Insert `key` and return whether it was absent. A key that is already
    /// live is not replaced and the call fails, so a caller cannot resurrect a
    /// consumed identifier by reserving it again.
    pub(crate) fn reserve(&self, key: String) -> bool {
        let now = std::time::Instant::now();
        let mut entries = self.entries.lock();
        if entries.len() >= self.capacity {
            Self::prune(&mut entries, now, self.ttl);
            if entries.len() >= self.capacity {
                // Still full: drop the oldest half rather than grow without a
                // bound. A dropped entry can at worst allow a replay inside the
                // remaining TTL, never a forged credential.
                let cutoff = entries.len().div_ceil(2);
                let keys: Vec<String> = entries.keys().take(cutoff).cloned().collect();
                for key in keys {
                    entries.remove(&key);
                }
            }
        }
        if entries.contains_key(&key) {
            return false;
        }
        entries.insert(key, now);
        true
    }

    /// Whether `key` is live, without consuming it. Used where a value must be
    /// checked before an expensive step and redeemed only after it succeeds.
    pub(crate) fn is_live(&self, key: &str) -> bool {
        let now = std::time::Instant::now();
        let entries = self.entries.lock();
        entries
            .get(key)
            .is_some_and(|inserted| now.duration_since(*inserted) < self.ttl)
    }

    /// Remove `key` and report whether it was live. This is the only way an
    /// identifier is redeemed, so redemption is single use under concurrency.
    pub(crate) fn consume(&self, key: &str) -> bool {
        let now = std::time::Instant::now();
        let mut entries = self.entries.lock();
        match entries.remove(key) {
            Some(inserted) => now.duration_since(inserted) < self.ttl,
            None => false,
        }
    }
}

/// Build a [`ClientIdentity`] for an externally authenticated principal.
///
/// The `token` is whatever the transport presented and is only kept so that a
/// reload or a diagnostic can refer to it; it is redacted from `Debug` and is
/// never logged.
pub(crate) fn identity_from_claims(
    token: String,
    user: String,
    roles: Vec<String>,
    tenant: Option<u64>,
    attributes: BTreeMap<String, Value>,
) -> ClientIdentity {
    ClientIdentity {
        token,
        user,
        roles,
        tenant,
        attributes,
    }
}
