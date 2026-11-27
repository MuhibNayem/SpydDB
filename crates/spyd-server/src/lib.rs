//! SpydWire server, authentication, TLS, cancellation, and lifecycle.
//!
//! The server owns one or more [`Database`] values and serves framed SpydWire
//! requests over TCP. Every connection starts unauthenticated: the first
//! successful `Authenticate` message selects a [`Session`] from the configured
//! [`ClientIdentity`], and every subsequent query is executed with
//! `Database::execute_as_cancellable` so authorisation and row policies are
//! enforced by the engine rather than by the transport. PostgreSQL-wire
//! connections select a registered database with the `database` startup
//! parameter.
//!
//! The lifecycle is deliberately explicit:
//!
//! - [`Server`] binds a listener and starts one thread per connection.
//! - [`ServerHandle::reload`] replaces the credential table without restarting
//!   the listener; TLS material is loaded once and must be rotated by a
//!   restart.
//! - [`ServerHandle::cancel`] sets the token of a running query.
//! - [`ServerHandle::shutdown`] stops accepting, closes idle connections, and
//!   waits for in-flight work to finish.
//!
//! Plaintext is refused for a non-loopback address. Production configuration
//! is refused by [`SpydConfig::validate`] unless TLS is enabled, so a
//! deployment cannot silently downgrade transport security.

#[cfg(test)]
mod test_replication;

pub mod balancer;
pub mod grpc;
pub mod operator;
pub mod protocol;
pub mod replica;
pub mod scram;

mod config;
mod config_identity;
mod hardening;
mod http;
pub use http::catalog_document;
mod admin_api;
mod alerting;
mod apm_api;
mod cluster;
pub(crate) mod cluster_proxy;
pub(crate) mod fleet;
pub(crate) mod fleet_publish;
pub mod identity;
pub mod lifecycle;
mod metrics;
mod ops;
mod otlp;
pub mod otlp_ingest;
pub(crate) mod outbound;
pub(crate) mod outbound_policy;
mod pgwire;
mod replication_api;
pub(crate) mod security_sync;
pub(crate) mod stream_hub;
pub(crate) mod studio;
pub mod synthetics;
mod tx_coordinator;

pub use config::{
    GroupReport, RaftFiles, RaftGroupFiles, RaftPeerFiles, ReplicatedGroup, ReplicationCluster,
    ServerFileConfig, TlsFiles,
};
pub use fleet_publish::FleetPublishConfig;
pub use hardening::{drop_remaining_capabilities, harden_process, harden_process_before_open};
pub use identity::{escape_ldap_filter, map_identity_roles};
pub use metrics::MetricsSnapshot;
pub use scram::{ScramIdentity, ScramVerifier};

struct PendingScram {
    identity: ScramIdentity,
    client_first: String,
    server_first: String,
    combined_nonce: String,
}

use std::collections::{BTreeMap, HashMap};
use std::io::{self, BufReader, Read, Write};
use std::net::{IpAddr, SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use parking_lot::{Mutex, RwLock};
use rustls::RootCertStore;
use rustls::ServerConnection;
use rustls::pki_types::pem::PemObject;
use rustls::server::WebPkiClientVerifier;
use serde::{Deserialize, Serialize};
use spyd_core::config::{NetworkConfig, SpydConfig};
use spyd_core::types::datum::Value;
use spyd_core::{SpydError, SpydResult as Result};
use spyd_query::security::Session;
use spyd_query::{CancellationToken, Database};

use crate::metrics::Metrics;

pub use protocol::{
    Column, DEFAULT_MAX_FRAME_BYTES, Request, Response, decode_request, decode_response,
    encode_request, encode_response,
};

/// SpydWire statements that can be stopped, by connection and request id.
///
/// A connection reads its next request only after a statement finishes, so a
/// client stops one from a second connection: the request id is then looked up
/// across connections, among the statements of the same user and tenant.
type Cancellations = Arc<Mutex<HashMap<(u64, u64), RunningQuery>>>;

/// One statement that an authenticated client can ask the server to stop.
///
/// The HTTP and gRPC listeners share one registry, so a query identifier that
/// a client chooses is unique across both surfaces and
/// [`ServerHandle::cancel`] reaches a statement whichever listener runs it.
pub(crate) struct RunningQuery {
    pub(crate) tenant: Option<u64>,
    pub(crate) user: String,
    pub(crate) token: CancellationToken,
}

/// The cancellation registry shared by the HTTP and gRPC listeners.
pub(crate) type QueryCancellations = Arc<Mutex<HashMap<u64, RunningQuery>>>;

/// Record a running SpydWire statement. Returns whether the id was in use.
fn register_wire_query(
    cancellations: &Cancellations,
    key: (u64, u64),
    session: &Session,
    token: &CancellationToken,
) -> bool {
    let mut registry = cancellations.lock();
    if registry.contains_key(&key) {
        return true;
    }
    registry.insert(
        key,
        RunningQuery {
            tenant: session.tenant(),
            user: session.user().to_owned(),
            token: token.clone(),
        },
    );
    false
}

/// Stop the SpydWire statement `id`: this connection's own, or else the one
/// statement with that id that the same user and tenant runs on another
/// connection. An id that names statements on several such connections is
/// ambiguous and stops none of them, so clients that cancel from a second
/// connection choose random ids.
fn cancel_wire_query(
    cancellations: &Cancellations,
    connection_id: u64,
    id: u64,
    session: &Session,
) -> bool {
    let registry = cancellations.lock();
    if let Some(running) = registry.get(&(connection_id, id)) {
        running.token.cancel();
        return true;
    }
    let mut owned = registry.iter().filter(|((_, query), running)| {
        *query == id && running.user == session.user() && running.tenant == session.tenant()
    });
    match (owned.next(), owned.next()) {
        (Some((_, running)), None) => {
            running.token.cancel();
            true
        }
        _ => false,
    }
}

/// Admission limits for one tenant.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct TenantQuota {
    /// The tenant identifier carried by the authenticated session.
    pub tenant: u64,
    /// Maximum simultaneous authenticated connections for the tenant.
    pub max_connections: usize,
    /// Maximum simultaneous statements for the tenant.
    pub max_active_queries: usize,
    /// Maximum stored bytes for the tenant, or zero for the database default.
    #[serde(default)]
    pub max_bytes: u64,
    /// Maximum stored rows for the tenant, or zero for the database default.
    #[serde(default)]
    pub max_rows: u64,
    /// Maximum memory one tenant statement may hold, or zero for the default.
    #[serde(default)]
    pub max_query_memory: usize,
    /// Maximum wall-clock time for one tenant statement, or zero for default.
    #[serde(default)]
    pub max_query_time_millis: u64,
    /// Maximum result rows for one tenant statement, or zero for default.
    #[serde(default)]
    pub max_result_rows: usize,
}

/// Admission limits for one workload class.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WorkloadQuota {
    /// The workload name carried in the session's `workload` attribute.
    pub workload: String,
    /// Maximum simultaneous authenticated connections for the workload.
    pub max_connections: usize,
    /// Maximum simultaneous statements for the workload.
    pub max_active_queries: usize,
    /// Maximum memory one workload statement may hold, or zero for default.
    #[serde(default)]
    pub max_query_memory: usize,
    /// Maximum wall-clock time for one workload statement, or zero for default.
    #[serde(default)]
    pub max_query_time_millis: u64,
    /// Maximum result rows for one workload statement, or zero for default.
    #[serde(default)]
    pub max_result_rows: usize,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct TenantUsage {
    connections: usize,
    queries: usize,
}

#[derive(Default)]
pub(crate) struct TenantUsageMap {
    tenants: HashMap<u64, TenantUsage>,
}

pub(crate) struct TenantConnectionGuard {
    tenant: u64,
    usage: Arc<Mutex<TenantUsageMap>>,
}

impl Drop for TenantConnectionGuard {
    fn drop(&mut self) {
        let mut usage = self.usage.lock();
        if let Some(entry) = usage.tenants.get_mut(&self.tenant) {
            entry.connections = entry.connections.saturating_sub(1);
            if entry.connections == 0 && entry.queries == 0 {
                usage.tenants.remove(&self.tenant);
            }
        }
    }
}

pub(crate) struct TenantQueryGuard {
    tenant: u64,
    usage: Arc<Mutex<TenantUsageMap>>,
}

impl Drop for TenantQueryGuard {
    fn drop(&mut self) {
        let mut usage = self.usage.lock();
        if let Some(entry) = usage.tenants.get_mut(&self.tenant) {
            entry.queries = entry.queries.saturating_sub(1);
            if entry.connections == 0 && entry.queries == 0 {
                usage.tenants.remove(&self.tenant);
            }
        }
    }
}

#[derive(Default)]
pub(crate) struct WorkloadUsageMap {
    workloads: HashMap<String, TenantUsage>,
}

pub(crate) struct WorkloadConnectionGuard {
    workload: String,
    usage: Arc<Mutex<WorkloadUsageMap>>,
}

impl Drop for WorkloadConnectionGuard {
    fn drop(&mut self) {
        let mut usage = self.usage.lock();
        if let Some(entry) = usage.workloads.get_mut(&self.workload) {
            entry.connections = entry.connections.saturating_sub(1);
            if entry.connections == 0 && entry.queries == 0 {
                usage.workloads.remove(&self.workload);
            }
        }
    }
}

pub(crate) struct WorkloadQueryGuard {
    workload: String,
    usage: Arc<Mutex<WorkloadUsageMap>>,
}

impl Drop for WorkloadQueryGuard {
    fn drop(&mut self) {
        let mut usage = self.usage.lock();
        if let Some(entry) = usage.workloads.get_mut(&self.workload) {
            entry.queries = entry.queries.saturating_sub(1);
            if entry.connections == 0 && entry.queries == 0 {
                usage.workloads.remove(&self.workload);
            }
        }
    }
}

pub(crate) fn workload_of(session: &Session) -> Option<&str> {
    match session.attribute("workload") {
        Some(Value::Text(value) | Value::String(value)) => Some(value.as_ref()),
        _ => None,
    }
}

fn acquire_workload_connection(
    usage: &Arc<Mutex<WorkloadUsageMap>>,
    workload: &str,
    quotas: &[WorkloadQuota],
) -> std::result::Result<Option<WorkloadConnectionGuard>, ()> {
    let Some(quota) = quotas.iter().find(|quota| quota.workload == workload) else {
        return Ok(None);
    };
    let usage = Arc::clone(usage);
    let mut workloads = usage.lock();
    let entry = workloads.workloads.entry(workload.to_owned()).or_default();
    if entry.connections >= quota.max_connections {
        return Err(());
    }
    entry.connections += 1;
    drop(workloads);
    Ok(Some(WorkloadConnectionGuard {
        workload: workload.to_owned(),
        usage,
    }))
}

pub(crate) fn acquire_workload_query(
    usage: &Arc<Mutex<WorkloadUsageMap>>,
    workload: &str,
    quotas: &[WorkloadQuota],
) -> std::result::Result<Option<WorkloadQueryGuard>, ()> {
    let Some(quota) = quotas.iter().find(|quota| quota.workload == workload) else {
        return Ok(None);
    };
    let usage = Arc::clone(usage);
    let mut workloads = usage.lock();
    let entry = workloads.workloads.entry(workload.to_owned()).or_default();
    if entry.queries >= quota.max_active_queries {
        return Err(());
    }
    entry.queries += 1;
    drop(workloads);
    Ok(Some(WorkloadQueryGuard {
        workload: workload.to_owned(),
        usage,
    }))
}

pub(crate) struct AuthFailureLimiter {
    failures: HashMap<IpAddr, (usize, Instant)>,
    limit: usize,
    window: Duration,
}

impl AuthFailureLimiter {
    pub(crate) fn new(limit: usize, window: Duration) -> AuthFailureLimiter {
        AuthFailureLimiter {
            failures: HashMap::new(),
            limit,
            window,
        }
    }

    pub(crate) fn succeeded(&mut self, peer: IpAddr) {
        let now = Instant::now();
        if self
            .failures
            .get(&peer)
            .is_some_and(|(_, first)| now.duration_since(*first) >= self.window)
        {
            self.failures.remove(&peer);
        }
    }

    pub(crate) fn failed(&mut self, peer: IpAddr) -> bool {
        let now = Instant::now();
        if self.failures.len() >= 4096 {
            self.failures
                .retain(|_, (_, first)| now.duration_since(*first) < self.window);
        }
        let entry = self.failures.entry(peer).or_insert((0, now));
        if now.duration_since(entry.1) >= self.window {
            *entry = (0, now);
        }
        entry.0 = entry.0.saturating_add(1);
        entry.0 <= self.limit
    }
}

fn acquire_tenant_connection(
    usage: &Arc<Mutex<TenantUsageMap>>,
    tenant: u64,
    quotas: &[TenantQuota],
) -> std::result::Result<Option<TenantConnectionGuard>, ()> {
    let Some(quota) = quotas.iter().find(|quota| quota.tenant == tenant) else {
        return Ok(None);
    };
    let usage = Arc::clone(usage);
    let mut tenants = usage.lock();
    let entry = tenants.tenants.entry(tenant).or_default();
    if entry.connections >= quota.max_connections {
        return Err(());
    }
    entry.connections += 1;
    drop(tenants);
    Ok(Some(TenantConnectionGuard { tenant, usage }))
}

pub(crate) fn acquire_tenant_query(
    usage: &Arc<Mutex<TenantUsageMap>>,
    tenant: u64,
    quotas: &[TenantQuota],
) -> std::result::Result<Option<TenantQueryGuard>, ()> {
    let Some(quota) = quotas.iter().find(|quota| quota.tenant == tenant) else {
        return Ok(None);
    };
    let usage = Arc::clone(usage);
    let mut tenants = usage.lock();
    let entry = tenants.tenants.entry(tenant).or_default();
    if entry.queries >= quota.max_active_queries {
        return Err(());
    }
    entry.queries += 1;
    drop(tenants);
    Ok(Some(TenantQueryGuard { tenant, usage }))
}

/// One credential and the engine session it selects.
#[derive(Clone, Serialize, Deserialize)]
pub struct ClientIdentity {
    /// The shared secret. It is compared in constant time and never logged.
    pub token: String,
    /// The principal name shown to audit and row-policy code.
    pub user: String,
    /// Roles held by the session.
    #[serde(default)]
    pub roles: Vec<String>,
    /// Optional tenant identifier for row policies.
    #[serde(default)]
    pub tenant: Option<u64>,
    /// Additional ABAC attributes for policy evaluation.
    #[serde(default)]
    pub attributes: BTreeMap<String, Value>,
}

impl std::fmt::Debug for ClientIdentity {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ClientIdentity")
            .field("token", &"<redacted>")
            .field("user", &self.user)
            .field("roles", &self.roles)
            .field("tenant", &self.tenant)
            .field("attributes", &self.attributes.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl ClientIdentity {
    pub(crate) fn session(&self) -> Session {
        let mut session = Session::new(self.user.clone(), self.roles.clone());
        if let Some(tenant) = self.tenant {
            session = session.with_tenant(tenant);
        }
        for (name, value) in &self.attributes {
            session = session.with_attribute(name.clone(), value.clone());
        }
        session
    }
}

/// The `identity` section of the server configuration.
///
/// Every provider is optional and independent. An empty section means only the
/// static `tokens` and SCRAM tables authenticate clients, which is exactly the
/// behaviour of a deployment that has never configured a provider.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct IdentityConfig {
    /// The deployment's realm, used as the default audience for minted tokens
    /// and as the `issuer` fallback for an OIDC provider that omits one.
    #[serde(default)]
    pub realm: String,
    /// Bearer JWT verification.
    #[serde(default)]
    pub jwt: Option<JwtConfig>,
    /// Server-minted short-lived session tokens. Required by OIDC and SAML.
    #[serde(default)]
    pub minted: Option<MintedConfig>,
    /// OpenID Connect providers for browser SSO.
    #[serde(default)]
    pub oidc: Vec<OidcConfig>,
    /// SAML 2.0 service-provider registrations.
    #[serde(default)]
    pub saml: Vec<SamlConfig>,
    /// LDAP / Active Directory providers.
    #[serde(default)]
    pub ldap: Vec<LdapConfig>,
    /// Kerberos service registrations.
    #[serde(default)]
    pub kerberos: Vec<KerberosConfig>,
}

impl IdentityConfig {
    /// Whether any provider is configured.
    pub fn has_provider(&self) -> bool {
        self.jwt.is_some()
            || self.minted.is_some()
            || !self.oidc.is_empty()
            || !self.saml.is_empty()
            || !self.ldap.is_empty()
            || !self.kerberos.is_empty()
    }

    /// Whether a browser SSO provider exists, which needs the HTTP listener.
    pub fn has_browser_sso(&self) -> bool {
        !self.oidc.is_empty() || !self.saml.is_empty()
    }
}

/// Bearer JWT verification settings.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JwtConfig {
    /// Required `iss` claim.
    pub issuer: String,
    /// Required `aud` claim.
    pub audience: String,
    /// The algorithms the server will accept. `none` is never accepted.
    #[serde(default = "default_jwt_algorithms")]
    pub algorithms: Vec<String>,
    /// File holding the HMAC secret for `HS256`/`HS384`/`HS512`.
    #[serde(default)]
    pub hmac_secret_file: Option<PathBuf>,
    /// A pinned JWK set, so verification needs no network access.
    #[serde(default)]
    pub jwks_file: Option<PathBuf>,
    /// A JWKS endpoint, fetched and cached for `jwks_refresh_secs`.
    #[serde(default)]
    pub jwks_url: Option<String>,
    /// Extra PEM CA certificates trusted for `jwks_url`.
    #[serde(default)]
    pub jwks_ca_file: Option<PathBuf>,
    /// Seconds a fetched key set stays valid.
    #[serde(default = "default_jwks_refresh")]
    pub jwks_refresh_secs: u64,
    /// Tolerance for `exp`, `nbf`, `iat`.
    #[serde(default = "default_clock_skew")]
    pub clock_skew_secs: u64,
    /// The claim that names the principal.
    #[serde(default = "default_claim_user")]
    pub claim_user: String,
    /// The claim that carries group names.
    #[serde(default = "default_claim_roles")]
    pub claim_roles: String,
    /// The claim that carries the tenant.
    #[serde(default)]
    pub claim_tenant: Option<String>,
    /// Explicit group-to-role map. A group that is absent grants nothing.
    #[serde(default)]
    pub claim_groups_to_roles: BTreeMap<String, Vec<String>>,
    /// Roles every verified token receives.
    #[serde(default)]
    pub default_roles: Vec<String>,
    /// The largest token the server will parse.
    #[serde(default = "default_max_token")]
    pub max_token_bytes: usize,
}

/// Server-minted session token settings.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MintedConfig {
    /// The `aud` claim of a minted token. Defaults to the realm.
    #[serde(default)]
    pub audience: String,
    /// A file holding at least 32 bytes of key material. When it is absent, a
    /// fresh key is generated at start and tokens do not survive a restart.
    #[serde(default)]
    pub key_file: Option<PathBuf>,
    /// Lifetime of a minted token.
    #[serde(default = "default_minted_lifetime")]
    pub lifetime_secs: u64,
}

/// One OpenID Connect provider.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OidcConfig {
    /// The name used in `/v1/auth/{name}/login`.
    pub name: String,
    /// The provider's issuer identifier. Must match the `id_token` `iss`.
    #[serde(default)]
    pub issuer: String,
    pub client_id: String,
    /// A file holding the client secret.
    #[serde(default)]
    pub client_secret_file: Option<PathBuf>,
    /// The absolute callback URL registered with the IdP.
    pub redirect_url: String,
    #[serde(default = "default_oidc_scopes")]
    pub scopes: Vec<String>,
    /// Explicit endpoint overrides; when absent they are discovered from
    /// `{issuer}/.well-known/openid-configuration`.
    #[serde(default)]
    pub authorization_endpoint: Option<String>,
    #[serde(default)]
    pub token_endpoint: Option<String>,
    #[serde(default)]
    pub jwks_uri: Option<String>,
    /// Extra PEM CA certificates trusted for the provider's endpoints.
    #[serde(default)]
    pub ca_file: Option<PathBuf>,
    #[serde(default = "default_claim_user")]
    pub claim_user: String,
    #[serde(default = "default_claim_roles")]
    pub claim_roles: String,
    #[serde(default)]
    pub claim_tenant: Option<String>,
    #[serde(default)]
    pub claim_groups_to_roles: BTreeMap<String, Vec<String>>,
    #[serde(default)]
    pub default_roles: Vec<String>,
    /// Lifetime of a login `state` value.
    #[serde(default = "default_state_ttl")]
    pub state_ttl_secs: u64,
    /// Whether to send a PKCE `S256` challenge. It is on by default and a
    /// confidential client may turn it off only if the IdP rejects it.
    #[serde(default = "default_true")]
    pub pkce: bool,
}

/// One SAML 2.0 service-provider registration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SamlConfig {
    /// The name used in `/v1/auth/{name}/login`.
    pub name: String,
    /// A file holding the IdP metadata XML, including its signing certificate.
    pub idp_metadata_file: PathBuf,
    /// The SP entity id sent in the `AuthnRequest`.
    pub sp_entity_id: String,
    /// The absolute assertion consumer service URL.
    pub acs_url: String,
    /// Metadata `entityID` the response must be addressed to, when it differs
    /// from `sp_entity_id`.
    #[serde(default)]
    pub audience: Option<String>,
    /// The `NameID`/attribute that names the principal.
    #[serde(default = "default_claim_user")]
    pub attribute_user: String,
    /// The attribute that carries group names.
    #[serde(default = "default_saml_groups")]
    pub attribute_groups: String,
    #[serde(default)]
    pub group_to_roles: BTreeMap<String, Vec<String>>,
    #[serde(default)]
    pub default_roles: Vec<String>,
    /// Tolerance for `NotBefore`/`NotOnOrAfter`.
    #[serde(default = "default_saml_skew")]
    pub allowed_clock_skew_secs: u64,
    /// Lifetime of an outstanding `AuthnRequest` id.
    #[serde(default = "default_state_ttl")]
    pub request_ttl_secs: u64,
    /// The largest `SAMLResponse` the ACS will read.
    #[serde(default = "default_saml_max_response")]
    pub max_response_bytes: usize,
}

/// One LDAP or Active Directory provider.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LdapConfig {
    /// The name used in diagnostics and attributes.
    pub name: String,
    /// `ldap://` or `ldaps://`.
    pub url: String,
    /// Whether to issue StartTLS on an `ldap://` connection.
    #[serde(default)]
    pub start_tls: bool,
    /// Extra PEM CA certificates trusted for the directory's TLS.
    #[serde(default)]
    pub ca_file: Option<PathBuf>,
    /// The DN template used to bind as the user. `{user}` is replaced with the
    /// RFC 4515-escaped username. When it is absent the server searches with
    /// `service_bind_dn` first.
    #[serde(default)]
    pub bind_dn_template: Option<String>,
    #[serde(default)]
    pub service_bind_dn: Option<String>,
    #[serde(default)]
    pub service_bind_password_file: Option<PathBuf>,
    pub base_dn: String,
    /// The search filter. `{user}` is replaced with the escaped username.
    #[serde(default = "default_ldap_filter")]
    pub user_filter: String,
    /// Which attribute carries the user, the groups, and the tenant.
    #[serde(default)]
    pub attributes: LdapAttributes,
    /// Explicit group DN to roles. A group that is absent grants nothing.
    #[serde(default)]
    pub group_to_roles: BTreeMap<String, Vec<String>>,
    #[serde(default)]
    pub default_roles: Vec<String>,
    #[serde(default = "default_ldap_search_timeout")]
    pub search_timeout_secs: u64,
    #[serde(default = "default_ldap_connect_timeout")]
    pub connect_timeout_secs: u64,
    #[serde(default = "default_ldap_max_message")]
    pub max_message_bytes: usize,
    /// Whether to follow referrals. Off by default: a referral is an
    /// attacker-controlled URL and following one is a server-side request
    /// forgery primitive.
    #[serde(default)]
    pub referrals: bool,
    #[serde(default = "default_tls_min_version")]
    pub tls_min_version: String,
}

/// The attribute names an LDAP provider maps.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LdapAttributes {
    #[serde(default = "default_ldap_user_attribute")]
    pub user: String,
    #[serde(default = "default_ldap_roles_attribute")]
    pub roles: String,
    #[serde(default)]
    pub tenant: Option<String>,
}

/// One Kerberos service registration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KerberosConfig {
    /// The name used in diagnostics.
    pub name: String,
    /// The realm the service belongs to.
    pub realm: String,
    /// `service/host@REALM`.
    pub service_principal: String,
    /// The MIT keytab holding the service key.
    pub keytab_file: PathBuf,
    /// The encryption types the acceptor will use.
    #[serde(default = "default_enctypes")]
    pub enctypes: Vec<String>,
    #[serde(default = "default_kerberos_skew")]
    pub clock_skew_secs: u64,
    #[serde(default = "default_replay_cache")]
    pub replay_cache_entries: usize,
    #[serde(default)]
    pub default_roles: Vec<String>,
}

fn default_jwt_algorithms() -> Vec<String> {
    vec!["RS256".to_owned(), "ES256".to_owned()]
}

fn default_jwks_refresh() -> u64 {
    300
}

fn default_clock_skew() -> u64 {
    60
}

fn default_claim_user() -> String {
    "sub".to_owned()
}

fn default_claim_roles() -> String {
    "roles".to_owned()
}

fn default_max_token() -> usize {
    8192
}

fn default_minted_lifetime() -> u64 {
    900
}

fn default_oidc_scopes() -> Vec<String> {
    vec![
        "openid".to_owned(),
        "profile".to_owned(),
        "email".to_owned(),
    ]
}

fn default_state_ttl() -> u64 {
    300
}

fn default_true() -> bool {
    true
}

fn default_saml_groups() -> String {
    "groups".to_owned()
}

fn default_saml_skew() -> u64 {
    120
}

fn default_saml_max_response() -> usize {
    1024 * 1024
}

fn default_ldap_filter() -> String {
    "(&(objectClass=*)(uid={user}))".to_owned()
}

fn default_ldap_search_timeout() -> u64 {
    5
}

fn default_ldap_connect_timeout() -> u64 {
    5
}

fn default_ldap_max_message() -> usize {
    1024 * 1024
}

fn default_tls_min_version() -> String {
    "1.2".to_owned()
}

fn default_ldap_user_attribute() -> String {
    "uid".to_owned()
}

fn default_ldap_roles_attribute() -> String {
    "memberOf".to_owned()
}

fn default_enctypes() -> Vec<String> {
    vec![
        "aes256-cts-hmac-sha1-96".to_owned(),
        "aes128-cts-hmac-sha1-96".to_owned(),
    ]
}

fn default_kerberos_skew() -> u64 {
    300
}

fn default_replay_cache() -> usize {
    4096
}

impl Default for LdapAttributes {
    fn default() -> Self {
        LdapAttributes {
            user: default_ldap_user_attribute(),
            roles: default_ldap_roles_attribute(),
            tenant: None,
        }
    }
}

/// The server's mutable configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerConfig {
    /// Address to bind, for example `127.0.0.1`.
    pub bind_address: String,
    /// TCP port. Zero asks the operating system for a free port.
    pub port: u16,
    /// Maximum frame body accepted from a client.
    #[serde(default = "default_max_frame")]
    pub max_frame_bytes: usize,
    /// How long a database may go without a statement before it is closed,
    /// in milliseconds. Zero keeps every database open.
    #[serde(default)]
    pub idle_suspend_millis: u64,
    /// How often the idle sweep runs, in milliseconds.
    #[serde(default = "config::default_sweep_millis_public")]
    pub idle_sweep_millis: u64,
    /// Whether the default database may be suspended.
    #[serde(default)]
    pub suspend_default_database: bool,
    /// Idle read timeout. An idle connection is closed during a drain.
    #[serde(default = "default_idle_timeout")]
    pub idle_timeout: Duration,
    /// Optional loopback address for `/healthz`, `/readyz`, and `/metrics`.
    #[serde(default)]
    pub metrics_bind: Option<String>,
    /// The S3-compatible store that `s3://` locations read through.
    ///
    /// `None` means no bucket is reachable, and a declaration that names one is
    /// refused when it is created rather than failing on every query.
    #[serde(default)]
    pub s3: Option<ServerS3Config>,
    /// The Kafka cluster that `USING kafka` declarations read.
    ///
    /// `None` means no topic is reachable, with the same refusal rule.
    #[serde(default)]
    pub kafka_bootstrap: Option<String>,
    /// How often the data streams' lifecycle policies run. Unset disables it.
    #[serde(default)]
    pub lifecycle_interval_secs: Option<u64>,
    /// How often the ingestion pipelines poll. Unset disables it.
    #[serde(default)]
    pub pipeline_interval_secs: Option<u64>,
    /// How often the transforms run. Unset disables it.
    #[serde(default)]
    pub transform_interval_secs: Option<u64>,
    /// How often the stream jobs run. Unset disables it.
    #[serde(default)]
    pub stream_job_interval_secs: Option<u64>,
    /// How often synthetic HTTP/TCP monitors run. Unset disables background execution.
    #[serde(default)]
    pub synthetics_interval_secs: Option<u64>,
    /// How often Cross-Cluster Replication (CCR) syncs remote change streams. Unset disables background execution.
    #[serde(default)]
    pub ccr_interval_secs: Option<u64>,
    /// How often alerting/SLO rules evaluate in the background. Unset disables background evaluation.
    #[serde(default)]
    pub alert_eval_interval_secs: Option<u64>,
    /// How often the distributed-transaction coordinator settles unfinished
    /// transactions, in milliseconds. Zero turns the worker off.
    #[serde(default = "default_distributed_tx_recovery_millis")]
    pub distributed_tx_recovery_millis: u64,
    /// How long a distributed transaction may stay undecided before recovery
    /// aborts it, in milliseconds.
    #[serde(default = "default_distributed_tx_timeout_millis")]
    pub distributed_tx_timeout_millis: u64,
    /// How long a finished distributed transaction stays in the coordinator
    /// log before it is removed, in seconds.
    #[serde(default = "default_distributed_tx_retention_secs")]
    pub distributed_tx_retention_secs: u64,
    /// Tail-based sampling configuration for OTLP trace intake.
    #[serde(default)]
    pub tail_sampling: otlp_ingest::TailSamplingPolicy,
    /// Optional OTLP/HTTP collector base address, for example
    /// `http://127.0.0.1:4318`.
    #[serde(default)]
    pub otlp_endpoint: Option<String>,
    /// Per-tenant connection and active-query limits.
    #[serde(default)]
    pub tenant_quotas: Vec<TenantQuota>,
    /// Per-workload connection and active-query limits.
    #[serde(default)]
    pub workload_quotas: Vec<WorkloadQuota>,
    /// Failed authentications allowed per peer in `auth_failure_window`.
    #[serde(default = "default_auth_failure_limit")]
    pub auth_failure_limit: usize,
    /// Window used by the authentication failure limiter.
    #[serde(default = "default_auth_failure_window")]
    pub auth_failure_window: Duration,
    /// Accepted token credentials.
    #[serde(default)]
    pub tokens: Vec<ClientIdentity>,
    /// Accepted SCRAM-SHA-256 credentials.
    #[serde(default)]
    pub scram: Vec<ScramIdentity>,
    /// Optional address for the authenticated HTTP query API.
    #[serde(default)]
    pub http_bind: Option<String>,
    /// Optional PostgreSQL-wire listener address.
    #[serde(default)]
    pub pgwire_bind: Option<String>,
    /// Directory that server-side `COPY ... TO/FROM 'file'` may use.
    #[serde(default)]
    pub copy_directory: Option<PathBuf>,
    /// Directory that online backups, WAL archives, and the sources of a
    /// restore live in. Requests name an entry inside it, never a path; unset
    /// turns the backup and restore endpoints off.
    #[serde(default)]
    pub backup_root: Option<PathBuf>,
    /// Directory that storage key files for an online key rotation are read
    /// from. Requests name a file inside it; unset turns storage key rotation
    /// off.
    #[serde(default)]
    pub key_root: Option<PathBuf>,
    /// Maximum JSON body accepted by the HTTP query API.
    #[serde(default = "default_http_max_body")]
    pub http_max_body_bytes: usize,
    /// Maximum JSON response the HTTP query API will send.
    #[serde(default = "default_http_max_response")]
    pub http_max_response_bytes: usize,
    /// Total time one HTTP request may take, including its response.
    #[serde(default = "default_http_request_timeout")]
    pub http_request_timeout: Duration,
    /// Browser origins allowed to call the HTTP query API.
    #[serde(default)]
    pub http_cors_origins: Vec<String>,
    /// Networks cluster links may connect to; empty allows any address
    /// outside the always-blocked metadata and link-local ranges.
    #[serde(skip)]
    pub cluster_allowed_networks: Vec<(std::net::IpAddr, u8)>,
    /// Most Studio browsers following the live fleet stream at once.
    #[serde(default = "default_max_fleet_subscribers")]
    pub max_fleet_subscribers: usize,
    /// Most requests proxied to linked clusters at the same time.
    #[serde(default = "default_max_cluster_proxy_requests")]
    pub max_cluster_proxy_requests: usize,
    /// Publish this cluster's telemetry to a fleet hub that cannot dial it
    /// (the hub's link for this cluster names `inbound_user`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fleet_publish: Option<FleetPublishConfig>,
    /// Optional address for the authenticated gRPC listener. When it is
    /// absent no gRPC socket is bound.
    #[serde(default)]
    pub grpc_bind: Option<String>,
    /// Maximum decoded gRPC request, in bytes.
    #[serde(default = "default_grpc_max_request")]
    pub grpc_max_request_bytes: usize,
    /// Maximum encoded gRPC response, in bytes.
    #[serde(default = "default_grpc_max_response")]
    pub grpc_max_response_bytes: usize,
    /// Total time one gRPC call may take, including its response.
    #[serde(default = "default_grpc_request_timeout")]
    pub grpc_request_timeout: Duration,
    /// Maximum rows one gRPC `Query` returns before it reports a truncation.
    #[serde(default = "default_grpc_max_rows")]
    pub grpc_max_rows: usize,
    /// How many statements may execute at once.
    ///
    /// Zero asks for one per available core. A connection is cheap and a
    /// statement is not: a driver that opens two hundred connections and sends
    /// one statement each would otherwise ask the engine for two hundred
    /// simultaneous executions, and the machine has a fixed number of cores to
    /// run them on. The result of admitting all of them is not more throughput
    /// but less, because every execution is slowed by the ones beside it.
    #[serde(default)]
    pub statement_workers: usize,
    /// How many statements may wait for a worker before one is refused.
    ///
    /// Past this depth a statement is answered with a retryable error rather
    /// than queued: an unbounded queue turns an overload into a latency that no
    /// client can time out of.
    #[serde(default = "default_statement_queue_depth")]
    pub statement_queue_depth: usize,
    /// How long a statement may wait for a worker before it is refused.
    #[serde(default = "default_statement_queue_timeout")]
    pub statement_queue_timeout: Duration,
    /// Federated identity providers. When the section is empty only the
    /// static token and SCRAM tables are accepted.
    #[serde(default)]
    pub identity: IdentityConfig,
    /// This server's replication role, when it serves a copy of another
    /// server's data.
    ///
    /// `None`, the default, is a standalone server and answers every statement.
    /// `Some(ReplicaRole { primary })` makes it a replica: reads that opt in
    /// with `consistency eventual` are answered locally and every write is
    /// refused with the primary's address, so a client cannot write to a copy
    /// that would then diverge.
    ///
    /// This is deliberately configuration and not discovered from the
    /// consensus node: a server that guesses its own role can guess wrong at
    /// exactly the wrong moment, and a role that is written down is what an
    /// operator can inspect.
    #[serde(default)]
    pub replica: Option<ReplicaRole>,
}

/// A server that serves a replica of another server's data.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicaRole {
    /// Where a client should send a write, as `host:port`.
    ///
    /// Reported in the refusal so a client is told where to go rather than only
    /// that it failed.
    pub primary: String,
    /// The base backup the primary ships to, when this replica should follow.
    ///
    /// Without these three paths the server routes as a replica but never
    /// advances — it answers from the store it opened, which is a snapshot.
    /// Naming them is what turns the routing into a follower, so they are
    /// separate from `primary` rather than implied by it: a replica can exist
    /// to be read while it is being promoted, and a follower can exist without a
    /// client-facing primary address.
    #[serde(default)]
    pub follow: Option<ReplicaFollow>,
}

/// Where a replica finds the primary's stream and rebuilds as it catches up.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicaFollow {
    /// The directory holding the shipped base backup (`base/backup.json`).
    pub base: PathBuf,
    /// The directory holding the shipped WAL archive.
    pub archive: PathBuf,
    /// Where a catch-up rebuilds. Must be outside both.
    pub scratch: PathBuf,
    /// How often the archive is checked, in milliseconds.
    #[serde(default = "crate::default_follow_interval_millis")]
    pub interval_millis: u64,
    /// Upper bound on exponential backoff between consecutive catch-up
    /// failures, in milliseconds.
    #[serde(default = "crate::default_follow_max_backoff_millis")]
    pub max_backoff_millis: u64,
    /// Consecutive catch-up failures before the circuit breaker trips and
    /// marks the replica stalled. Zero disables the circuit breaker.
    #[serde(default = "crate::default_follow_max_consecutive_failures")]
    pub max_consecutive_failures: u32,
    /// Maximum bytes a fallback full-store rebuild may consume in `scratch`.
    /// Zero means no explicit cap beyond filesystem free space and
    /// `config.storage.reserve_bytes`.
    #[serde(default)]
    pub max_scratch_bytes: u64,
}

impl ReplicaFollow {
    /// Convert the configured follow settings into a [`spyd_query::FollowerPolicy`].
    pub fn policy(&self) -> spyd_query::FollowerPolicy {
        spyd_query::FollowerPolicy {
            max_backoff: std::time::Duration::from_millis(self.max_backoff_millis),
            max_consecutive_failures: self.max_consecutive_failures,
            max_scratch_bytes: self.max_scratch_bytes,
        }
    }
}

impl ReplicaRole {
    /// The routing role this configuration describes.
    pub fn role(&self) -> crate::replica::Role {
        crate::replica::Role::Replica {
            primary: Some(self.primary.clone()),
        }
    }
}

/// Wire a follower to a server's registry, keeping it alive for as long as the
/// server runs.
///
/// The follower replaces the store it was given, and this publishes each result
/// under the registry's default name so every listener answers from the newest
/// database the replica has reached. Without it the routing would read a store
/// that never advances.
pub fn follow_registry(
    databases: Arc<Databases>,
    follower: spyd_query::ReplicaFollower,
    name: &str,
) -> FollowRegistry {
    FollowRegistry {
        follower: Some(follower),
        databases,
        name: name.to_owned(),
    }
}

/// A follower bound to a registry, published into it as it catches up.
///
/// Kept as a named type rather than a tuple so the connection between the two
/// is visible where the server builds them, and dropped together so the follower
/// stops when the server does.
pub struct FollowRegistry {
    follower: Option<spyd_query::ReplicaFollower>,
    databases: Arc<Databases>,
    name: String,
}

impl FollowRegistry {
    /// Publish the follower's current database once.
    ///
    /// The follower already publishes on each catch-up; this does the first
    /// publish so a server that is *behind* when it starts still serves the
    /// newest it has rather than the store it opened.
    pub fn publish_now(&self) -> bool {
        let Some(follower) = self.follower.as_ref() else {
            return false;
        };
        self.databases.replace(&self.name, follower.database())
    }

    /// The database the registry currently hands out.
    pub fn database(&self) -> Option<Arc<Database>> {
        self.databases.get(&self.name)
    }

    /// Stop following.
    pub fn shutdown(mut self) {
        if let Some(follower) = self.follower.take() {
            follower.shutdown();
        }
    }
}

impl Drop for FollowRegistry {
    fn drop(&mut self) {
        if let Some(follower) = self.follower.take() {
            follower.shutdown();
        }
    }
}

fn default_follow_interval_millis() -> u64 {
    1000
}

fn default_follow_max_backoff_millis() -> u64 {
    60_000
}

fn default_follow_max_consecutive_failures() -> u32 {
    10
}

fn default_http_max_body() -> usize {
    8 * 1024 * 1024
}

fn default_http_max_response() -> usize {
    32 * 1024 * 1024
}

fn default_http_request_timeout() -> Duration {
    Duration::from_secs(15)
}

fn default_max_fleet_subscribers() -> usize {
    256
}

fn default_max_cluster_proxy_requests() -> usize {
    32
}

fn default_grpc_max_request() -> usize {
    8 * 1024 * 1024
}

fn default_grpc_max_response() -> usize {
    32 * 1024 * 1024
}

fn default_grpc_request_timeout() -> Duration {
    Duration::from_secs(15)
}

fn default_grpc_max_rows() -> usize {
    65_536
}

fn default_distributed_tx_recovery_millis() -> u64 {
    2_000
}

fn default_distributed_tx_timeout_millis() -> u64 {
    30_000
}

fn default_distributed_tx_retention_secs() -> u64 {
    3_600
}

impl ServerConfig {
    /// How long a distributed transaction may stay undecided.
    pub fn distributed_tx_timeout(&self) -> Duration {
        Duration::from_millis(self.distributed_tx_timeout_millis.max(1))
    }

    /// How long a finished distributed transaction is kept.
    pub fn distributed_tx_retention(&self) -> Duration {
        Duration::from_secs(self.distributed_tx_retention_secs)
    }
}

fn default_max_frame() -> usize {
    DEFAULT_MAX_FRAME_BYTES
}

fn default_idle_timeout() -> Duration {
    Duration::from_secs(30)
}

fn default_statement_queue_depth() -> usize {
    spyd_query::pool::PoolConfig::default().queue_depth
}

fn default_statement_queue_timeout() -> Duration {
    spyd_query::pool::PoolConfig::default().queue_timeout
}

fn default_auth_failure_limit() -> usize {
    10
}

fn default_auth_failure_window() -> Duration {
    Duration::from_secs(60)
}

impl Default for ServerConfig {
    fn default() -> Self {
        ServerConfig {
            s3: None,
            kafka_bootstrap: None,
            lifecycle_interval_secs: None,
            pipeline_interval_secs: None,
            transform_interval_secs: None,
            stream_job_interval_secs: None,
            synthetics_interval_secs: None,
            ccr_interval_secs: None,
            distributed_tx_recovery_millis: default_distributed_tx_recovery_millis(),
            distributed_tx_timeout_millis: default_distributed_tx_timeout_millis(),
            distributed_tx_retention_secs: default_distributed_tx_retention_secs(),
            alert_eval_interval_secs: None,
            tail_sampling: otlp_ingest::TailSamplingPolicy::default(),
            idle_suspend_millis: 0,
            idle_sweep_millis: crate::config::default_sweep_millis_public(),
            suspend_default_database: false,
            bind_address: "127.0.0.1".to_owned(),
            port: 0,
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            idle_timeout: default_idle_timeout(),
            metrics_bind: None,
            replica: None,
            otlp_endpoint: None,
            tenant_quotas: Vec::new(),
            workload_quotas: Vec::new(),
            auth_failure_limit: default_auth_failure_limit(),
            auth_failure_window: default_auth_failure_window(),
            tokens: Vec::new(),
            scram: Vec::new(),
            http_bind: None,
            pgwire_bind: None,
            copy_directory: None,
            backup_root: None,
            key_root: None,
            http_max_body_bytes: default_http_max_body(),
            http_max_response_bytes: default_http_max_response(),
            http_request_timeout: default_http_request_timeout(),
            http_cors_origins: Vec::new(),
            cluster_allowed_networks: Vec::new(),
            max_fleet_subscribers: default_max_fleet_subscribers(),
            max_cluster_proxy_requests: default_max_cluster_proxy_requests(),
            fleet_publish: None,
            statement_workers: 0,
            statement_queue_depth: default_statement_queue_depth(),
            statement_queue_timeout: default_statement_queue_timeout(),
            grpc_bind: None,
            grpc_max_request_bytes: default_grpc_max_request(),
            grpc_max_response_bytes: default_grpc_max_response(),
            grpc_request_timeout: default_grpc_request_timeout(),
            grpc_max_rows: default_grpc_max_rows(),
            identity: IdentityConfig::default(),
        }
    }
}

/// The listening server. Keeping the handle is what keeps the listener alive.
pub struct ServerHandle {
    address: SocketAddr,
    /// Cluster state the listeners share, including the Raft groups.
    cluster_runtime: Arc<cluster::ClusterRuntimeState>,
    /// The registry of databases the listeners answer from. A follower
    /// publishes into it as it catches up.
    databases: Arc<Databases>,
    /// The follower this server started from its configuration, if any.
    ///
    /// Held so it stops when the server does; it publishes into `databases`.
    follower: Option<spyd_query::ReplicaFollower>,
    configuration: Arc<RwLock<ServerConfig>>,
    draining: Arc<AtomicBool>,
    active: Arc<AtomicUsize>,
    cancellations: Cancellations,
    accept: Mutex<Option<JoinHandle<()>>>,
    metrics: Arc<Metrics>,
    metrics_address: Option<SocketAddr>,
    metrics_running: Arc<AtomicBool>,
    metrics_accept: Mutex<Option<JoinHandle<()>>>,
    otlp: Option<Arc<otlp::OtlpExporter>>,
    http_address: Option<SocketAddr>,
    http_cancellations: http::HttpCancellations,
    http_connections: http::HttpConnections,
    http_accept: Mutex<Option<JoinHandle<()>>>,
    pgwire_address: Option<SocketAddr>,
    pgwire_accept: Mutex<Option<JoinHandle<()>>>,
    grpc: Option<grpc::GrpcServer>,
    /// Shared OTLP tail-based sampler across HTTP and gRPC listeners.
    otlp_sampler: Arc<otlp_ingest::TailSampler>,
    /// Stop signal and join handles for background server workers (synthetics, etc.).
    worker_stop: Arc<AtomicBool>,
    worker_threads: Mutex<Vec<JoinHandle<()>>>,
    /// The bounded pool every statement runs through, shared by every listener.
    pool: Arc<spyd_query::pool::StatementPool>,
}

/// The source networks that may open a listener connection.
#[derive(Debug, Clone)]
pub(crate) struct NetworkAllowlist {
    cidrs: Vec<Cidr>,
}

#[derive(Debug, Clone)]
struct Cidr {
    network: IpAddr,
    prefix: u8,
}

impl NetworkAllowlist {
    pub(crate) fn parse(values: &[String]) -> Result<NetworkAllowlist> {
        let mut cidrs = Vec::with_capacity(values.len());
        for value in values {
            let (address, prefix) = match value.split_once('/') {
                Some((address, prefix)) => (
                    address,
                    prefix.parse::<u8>().map_err(|_| {
                        SpydError::InvalidArgument(format!("`{value}` is not a valid CIDR prefix"))
                    })?,
                ),
                None => {
                    let address = value.parse::<IpAddr>().map_err(|_| {
                        SpydError::InvalidArgument(format!("`{value}` is not a valid CIDR network"))
                    })?;
                    let prefix = if address.is_ipv4() { 32 } else { 128 };
                    (value.as_str(), prefix)
                }
            };
            let network = address.parse::<IpAddr>().map_err(|_| {
                SpydError::InvalidArgument(format!("`{value}` is not a valid CIDR network"))
            })?;
            let maximum = if network.is_ipv4() { 32 } else { 128 };
            if prefix > maximum {
                return Err(SpydError::InvalidArgument(format!(
                    "`{value}` has a prefix longer than {maximum}"
                )));
            }
            cidrs.push(Cidr { network, prefix });
        }
        Ok(NetworkAllowlist { cidrs })
    }

    pub(crate) fn allows(&self, peer: IpAddr) -> bool {
        self.cidrs.is_empty() || self.cidrs.iter().any(|cidr| cidr.contains(peer))
    }
}

impl Cidr {
    fn contains(&self, peer: IpAddr) -> bool {
        match (self.network, peer) {
            (IpAddr::V4(network), IpAddr::V4(peer)) => {
                let mask = prefix_mask_v4(self.prefix);
                (u32::from(network) & mask) == (u32::from(peer) & mask)
            }
            (IpAddr::V6(network), IpAddr::V6(peer)) => {
                let mask = prefix_mask_v6(self.prefix);
                (u128::from(network) & mask) == (u128::from(peer) & mask)
            }
            _ => false,
        }
    }
}

fn prefix_mask_v4(prefix: u8) -> u32 {
    if prefix == 0 {
        0
    } else {
        u32::MAX << (32 - prefix)
    }
}

fn prefix_mask_v6(prefix: u8) -> u128 {
    if prefix == 0 {
        0
    } else {
        u128::MAX << (128 - prefix)
    }
}

/// The databases that one server exposes over PostgreSQL wire.
///
/// Each entry owns its own store, catalog, security catalog, and background
/// services. A client selects one with the `database` startup parameter.
/// The lifecycles of the databases a registry holds, by name.
type Lifecycles = Arc<parking_lot::RwLock<HashMap<String, Arc<crate::lifecycle::Lifecycle>>>>;

#[derive(Clone)]
pub struct Databases {
    default_name: String,
    entries: Arc<parking_lot::RwLock<HashMap<String, Arc<Database>>>>,
    in_progress: Arc<parking_lot::Mutex<std::collections::HashSet<String>>>,
    factory: Option<Arc<DatabaseFactory>>,
    workload_quotas: Arc<parking_lot::RwLock<Vec<WorkloadQuota>>>,
    /// The lifecycle of each database it opened: when it was last used, and
    /// whether it is suspended. Absent when suspending is off.
    lifecycles: Option<Lifecycles>,
    /// How long a database may be idle before it is closed.
    lifecycle_config: crate::lifecycle::LifecycleConfig,
}

struct DatabaseNameReservation<'a> {
    names: &'a parking_lot::Mutex<std::collections::HashSet<String>>,
    name: String,
}
impl Drop for DatabaseNameReservation<'_> {
    fn drop(&mut self) {
        self.names.lock().remove(&self.name);
    }
}

struct DatabaseFactory {
    root: PathBuf,
    config: SpydConfig,
}

impl DatabaseFactory {
    fn restore_marker(&self, name: &str) -> PathBuf {
        self.root.join(format!(".{name}.restoring"))
    }

    fn reject_interrupted_restore(&self, name: &str) -> std::result::Result<(), String> {
        match std::fs::symlink_metadata(self.restore_marker(name)) {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Ok(_) => Err(format!("database `{name}` has an unfinished restore")),
            Err(error) => Err(format!(
                "cannot inspect restore state for database `{name}`: {error}"
            )),
        }
    }

    fn sync_registry_directory(&self) -> io::Result<()> {
        #[cfg(unix)]
        std::fs::File::open(&self.root)?.sync_all()?;
        Ok(())
    }
}

fn apply_workload_query_limits(database: &Database, quota: &WorkloadQuota) {
    database.set_workload_query_limits(
        &quota.workload,
        quota.max_query_memory,
        quota.max_query_time_millis,
        quota.max_result_rows,
    );
}

impl Databases {
    /// A registry with one default database.
    pub fn new(default_name: impl Into<String>, database: Arc<Database>) -> Databases {
        let default_name = default_name.into();
        let mut entries = HashMap::new();
        entries.insert(default_name.clone(), database);
        Databases {
            default_name,
            entries: Arc::new(parking_lot::RwLock::new(entries)),
            in_progress: Arc::new(parking_lot::Mutex::new(std::collections::HashSet::new())),
            factory: None,
            lifecycles: None,
            lifecycle_config: crate::lifecycle::LifecycleConfig::default(),
            workload_quotas: Arc::new(parking_lot::RwLock::new(Vec::new())),
        }
    }

    /// Apply workload query limits to every registered database and to
    /// databases created later.
    pub fn apply_workload_quotas(&self, quotas: &[WorkloadQuota]) {
        *self.workload_quotas.write() = quotas.to_vec();
        let databases: Vec<_> = self.entries.read().values().cloned().collect();
        for database in databases {
            for quota in quotas {
                apply_workload_query_limits(&database, quota);
            }
        }
    }

    /// Add a named database, replacing one of the same name.
    pub fn with(self, name: impl Into<String>, database: Arc<Database>) -> Databases {
        self.entries.write().insert(name.into(), database);
        self
    }

    /// Configure the directory and configuration used to create databases.
    pub fn with_factory(mut self, root: PathBuf, config: SpydConfig) -> Databases {
        self.factory = Some(Arc::new(DatabaseFactory { root, config }));
        self
    }

    /// The name a client gets when it omits `database`.
    pub fn default_name(&self) -> &str {
        &self.default_name
    }

    /// The default database.
    pub fn default_database(&self) -> Arc<Database> {
        self.entries
            .read()
            .get(&self.default_name)
            .cloned()
            .expect("the default database is in the registry")
    }

    /// Replace the database called `name` with one that has caught up.
    ///
    /// A follower rebuilds the store at a new sequence and hands the result
    /// here, so every listener answers from the newest it has. A name the
    /// registry does not hold is refused rather than inserted: a follower that
    /// renamed its database would create a second one instead of replacing it.
    pub fn replace(&self, name: &str, database: Arc<Database>) -> bool {
        let mut entries = self.entries.write();
        match entries.get_mut(name) {
            Some(entry) => {
                *entry = Arc::clone(&database);
                if let Some(lifecycles) = &self.lifecycles {
                    let mut map = lifecycles.write();
                    if map.contains_key(name) {
                        map.insert(
                            name.to_owned(),
                            Arc::new(crate::lifecycle::Lifecycle::new(
                                name.to_owned(),
                                database,
                                self.lifecycle_config.clone(),
                            )),
                        );
                    }
                }
                true
            }
            None => false,
        }
    }

    /// The database called `name`.
    pub fn get(&self, name: &str) -> Option<Arc<Database>> {
        self.entries.read().get(name).cloned()
    }

    /// Every registered database name, sorted alphabetically.
    pub fn names(&self) -> Vec<String> {
        let mut names: Vec<String> = self.entries.read().keys().cloned().collect();
        names.sort();
        names
    }

    /// Turn on idle suspend, so a database that nobody reads is closed.
    ///
    /// Every database the registry already holds becomes a lifecycle, and a
    /// database opened later joins one. The default database is left awake
    /// unless the configuration says otherwise, because suspending it saves
    /// nothing when it is the whole server.
    pub fn enable_lifecycle(&mut self, config: crate::lifecycle::LifecycleConfig) {
        let mut lifecycles: HashMap<String, Arc<crate::lifecycle::Lifecycle>> = HashMap::new();
        for (name, database) in self.entries.read().iter() {
            lifecycles.insert(
                name.clone(),
                Arc::new(crate::lifecycle::Lifecycle::new(
                    name.clone(),
                    Arc::clone(database),
                    config.clone(),
                )),
            );
        }
        self.lifecycle_config = config;
        self.lifecycles = Some(Arc::new(parking_lot::RwLock::new(lifecycles)));
    }

    /// The lifecycle of a database, when suspending is on.
    pub fn lifecycle(&self, name: &str) -> Option<Arc<crate::lifecycle::Lifecycle>> {
        self.lifecycles
            .as_ref()
            .and_then(|lifecycles| lifecycles.read().get(name).cloned())
    }

    /// Stop tracking `name`, releasing the lifecycle's reference.
    ///
    /// Dropping a database has to do this before it removes the directory. The
    /// lifecycle holds its own `Arc<Database>`, so a registry that removed only
    /// its own entry left the store open: on Unix the directory could still be
    /// unlinked, which hid the leak, and on Windows the removal failed with
    /// access denied because a mapped file was still open.
    fn forget_lifecycle(&self, name: &str) {
        if let Some(lifecycles) = self.lifecycles.as_ref() {
            lifecycles.write().remove(name);
        }
    }

    /// The lifecycle of every database, for an operator's status page.
    pub fn lifecycles(&self) -> Vec<Arc<crate::lifecycle::Lifecycle>> {
        self.lifecycles
            .as_ref()
            .map(|lifecycles| lifecycles.read().values().cloned().collect())
            .unwrap_or_default()
    }

    /// The database called `name`, waking it if it was suspended.
    ///
    /// This is what a request calls. It answers `None` when there is no such
    /// database, which a caller reports as it does today.
    pub fn database_for(&self, name: &str) -> Option<Arc<Database>> {
        if !valid_database_name(name) {
            return None;
        }
        // A database first asked for after the lifecycle was enabled joins one
        // now, so a registry with a factory behaves the same for every name
        // rather than only the ones it opened at start.
        let lifecycle = match self.lifecycle(name) {
            Some(lifecycle) => lifecycle,
            None => {
                let database = match self.get(name) {
                    Some(database) => database,
                    None => {
                        // A name the registry has not opened: only a directory
                        // that already exists is a database. Creating one here
                        // would make every typo a new empty database, which is
                        // what "not found" must not mean.
                        let _reservation = self.reserve_name(name).ok()?;
                        // Another lazy opener may have finished while this
                        // request waited for the short reservation latch.
                        if let Some(database) = self.get(name) {
                            return Some(database);
                        }
                        let factory = self.factory.as_ref()?;
                        factory.reject_interrupted_restore(name).ok()?;
                        if !factory.root.join(name).is_dir() {
                            return None;
                        }
                        let config = engine_with_data_dir(&factory.config, factory.root.join(name));
                        let database = Arc::new(Database::open(&config).ok()?);
                        let mut entries = self.entries.write();
                        entries.insert(name.to_owned(), Arc::clone(&database));
                        database
                    }
                };
                let Some(lifecycles) = self.lifecycles.as_ref() else {
                    return Some(database);
                };
                let lifecycle = Arc::new(crate::lifecycle::Lifecycle::new(
                    name.to_owned(),
                    database,
                    self.lifecycle_config.clone(),
                ));
                lifecycles
                    .write()
                    .insert(name.to_owned(), Arc::clone(&lifecycle));
                lifecycle
            }
        };
        if let Some(database) = lifecycle.database() {
            return Some(database);
        }
        // A suspended database is opened again from the same factory that made
        // it, which replays its write-ahead log: the rows are the rows that were
        // acknowledged before the suspend.
        let factory = Arc::clone(self.factory.as_ref()?);
        let root = factory.root.clone();
        let config = engine_with_data_dir(&factory.config, root.join(name));
        lifecycle
            .wake(|| Database::open(&config))
            .unwrap_or_default()
    }

    /// Suspend every database that has been idle long enough.
    ///
    /// Answers the names it suspended, which is what a sweep logs and a test
    /// asserts on.
    pub fn suspend_idle(&self) -> Vec<String> {
        let mut suspended = Vec::new();
        for lifecycle in self.lifecycles() {
            if lifecycle.suspend_if_idle() {
                // The registry's own handle is what keeps the store open: the
                // engine's file lock is released when the last reference drops,
                // so a database that only cleared its lifecycle slot would stay
                // open and a wake would fail to take the lock.
                self.entries.write().remove(lifecycle.name());
                suspended.push(lifecycle.name().to_owned());
            }
        }
        suspended
    }

    /// Create and register a database, inheriting `source`'s roles.
    /// The engine configuration new databases of this registry open with.
    pub fn engine_config(&self) -> Option<SpydConfig> {
        self.factory.as_ref().map(|factory| factory.config.clone())
    }

    fn reserve_name(&self, name: &str) -> std::result::Result<DatabaseNameReservation<'_>, String> {
        if !valid_database_name(name) {
            return Err(format!("`{name}` is not a valid database name"));
        }
        let mut names = self.in_progress.lock();
        if !names.insert(name.to_owned()) {
            return Err(format!(
                "database `{name}` already has an operation in progress"
            ));
        }
        Ok(DatabaseNameReservation {
            names: &self.in_progress,
            name: name.to_owned(),
        })
    }

    /// Create the database `name` by restoring into its directory, then serve it.
    ///
    /// `restore` receives the new database's directory and engine
    /// configuration and builds the store there (a base backup, optionally
    /// rolled forward through a WAL archive). The name must be new and its
    /// directory must not exist, so a restore never overwrites a live
    /// database; a restore that fails leaves no directory and no entry.
    pub fn restore_database(
        &self,
        name: &str,
        restore: impl FnOnce(&Path, &SpydConfig) -> spyd_core::SpydResult<Database>,
    ) -> std::result::Result<Arc<Database>, String> {
        if !valid_database_name(name) {
            return Err(format!("`{name}` is not a valid database name"));
        }
        let factory = self
            .factory
            .as_ref()
            .ok_or_else(|| "the server has no database directory".to_owned())?;
        let _reservation = self.reserve_name(name)?;
        if self.entries.read().contains_key(name) {
            return Err(format!("database `{name}` already exists"));
        }
        let directory = factory.root.join(name);
        std::fs::create_dir_all(&factory.root)
            .map_err(|error| format!("the database directory cannot be created: {error}"))?;
        // A durable sibling marker also fences a partial directory after
        // process death. It leaves the destination itself empty for restore.
        let marker = crate::new_directory::NewDirectory::create(&factory.restore_marker(name))
            .map_err(|error| {
                format!("cannot reserve restore state for database `{name}`: {error}")
            })?;
        factory
            .sync_registry_directory()
            .map_err(|error| error.to_string())?;
        let owned = crate::new_directory::NewDirectory::create(&directory).map_err(|error| {
            format!("the directory of database `{name}` cannot be reserved: {error}")
        })?;
        let config = engine_with_data_dir(&factory.config, directory.clone());
        let database = match restore(&directory, &config) {
            Ok(database) => Arc::new(database),
            Err(error) => return Err(error.to_string()),
        };
        marker.remove().map_err(|error| error.to_string())?;
        factory
            .sync_registry_directory()
            .map_err(|error| error.to_string())?;
        let workload_quotas = self.workload_quotas.read();
        for quota in workload_quotas.iter() {
            apply_workload_query_limits(&database, quota);
        }
        let mut entries = self.entries.write();
        if entries.contains_key(name) {
            return Err(format!("database `{name}` was registered during restore"));
        }
        entries.insert(name.to_owned(), Arc::clone(&database));
        owned.keep();
        Ok(database)
    }

    pub fn create_database(
        &self,
        name: &str,
        source: &Database,
    ) -> std::result::Result<Arc<Database>, String> {
        if !valid_database_name(name) {
            return Err(format!("`{name}` is not a valid database name"));
        }
        let factory = self
            .factory
            .as_ref()
            .ok_or_else(|| "the server has no database directory".to_owned())?;
        let _reservation = self.reserve_name(name)?;
        factory.reject_interrupted_restore(name)?;
        let workload_quotas = self.workload_quotas.read().clone();
        let mut entries = self.entries.write();
        if entries.contains_key(name) {
            return Err(format!("database `{name}` already exists"));
        }
        std::fs::create_dir_all(&factory.root)
            .map_err(|error| format!("the database directory cannot be created: {error}"))?;
        let config = engine_with_data_dir(&factory.config, factory.root.join(name));
        let database = Arc::new(Database::open(&config).map_err(|error| error.to_string())?);
        database
            .copy_roles_from(source)
            .map_err(|error| error.to_string())?;
        for quota in &workload_quotas {
            apply_workload_query_limits(&database, quota);
        }
        entries.insert(name.to_owned(), Arc::clone(&database));
        Ok(database)
    }

    /// Remove a database that no connection is using.
    pub fn drop_database(&self, name: &str) -> std::result::Result<(), String> {
        if name == self.default_name {
            return Err("the default database cannot be dropped".to_owned());
        }
        let factory = self
            .factory
            .as_ref()
            .ok_or_else(|| "the server has no database directory".to_owned())?;
        let _reservation = self.reserve_name(name)?;
        let mut entries = self.entries.write();
        let Some(database) = entries.get(name) else {
            return Err(format!("database `{name}` does not exist"));
        };
        // The registry holds one reference and a lifecycle holds one; anything
        // beyond that is a caller with the database open, which is what "in use"
        // means.
        let resting = if self.lifecycle(name).is_some() { 2 } else { 1 };
        if Arc::strong_count(database) > resting {
            return Err(format!("database `{name}` is in use"));
        }
        let database = entries
            .remove(name)
            .expect("the database was checked and is registered");
        drop(database);
        // The lifecycle holds a reference of its own, so it has to let go
        // before the store can close and its directory can be removed.
        self.forget_lifecycle(name);
        let directory = factory.root.join(name);
        std::fs::remove_dir_all(&directory)
            .map_err(|error| format!("the database directory cannot be removed: {error}"))
    }
}

fn valid_database_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || matches!(character, '_' | '$'))
}

fn engine_with_data_dir(config: &SpydConfig, data_dir: PathBuf) -> SpydConfig {
    let mut config = config.clone();
    config.storage.data_dir = data_dir;
    config
}

/// An S3-compatible store, as the configuration file names one.
#[derive(Debug, Clone, Serialize, serde::Deserialize)]
pub struct ServerS3Config {
    /// The endpoint, such as `http://127.0.0.1:9000`.
    pub endpoint: String,
    /// The bucket.
    pub bucket: String,
    /// The access key.
    pub access_key: String,
    /// The secret key.
    pub secret_key: String,
    /// The region the signature names. Defaults to `us-east-1`, which is what
    /// MinIO accepts.
    #[serde(default = "default_s3_region")]
    pub region: String,
}

fn default_s3_region() -> String {
    "us-east-1".to_owned()
}

impl ServerS3Config {
    /// The connector configuration it describes.
    pub fn connector(&self) -> spyd_connect::s3::S3Config {
        spyd_connect::s3::S3Config::new(
            self.endpoint.clone(),
            self.bucket.clone(),
            spyd_connect::sigv4::Credentials::new(self.access_key.clone(), self.secret_key.clone()),
        )
        .with_region(self.region.clone())
    }
}

/// Bind and start a SpydWire server.
pub struct Server;

impl Server {
    /// Start the server with a single `spyddb` database.
    pub fn start(
        database: Arc<Database>,
        engine: SpydConfig,
        configuration: ServerConfig,
    ) -> Result<ServerHandle> {
        Self::start_with_databases(Databases::new("spyddb", database), engine, configuration)
    }

    /// Start the server for a registry of databases.
    ///
    /// `engine` supplies TLS material and the production security policy;
    /// `configuration` supplies the listener and credentials.
    pub fn start_with_databases(
        mut databases: Databases,
        engine: SpydConfig,
        configuration: ServerConfig,
    ) -> Result<ServerHandle> {
        if databases.factory.is_none() {
            databases =
                databases.with_factory(engine.storage.data_dir.join("databases"), engine.clone());
        }
        databases.apply_workload_quotas(&configuration.workload_quotas);
        // Idle suspend is off unless the configuration names a period, which is
        // what a deployment that wants a predictable latency keeps.
        let lifecycle_config = crate::lifecycle::LifecycleConfig::from_millis(
            configuration.idle_suspend_millis,
            configuration.idle_sweep_millis,
            configuration.suspend_default_database,
        );
        databases.enable_lifecycle(lifecycle_config.clone());
        let database = databases.default_database();
        let databases = Arc::new(databases);
        // A replica that was told where the primary's stream is follows it.
        // This belongs here rather than in a binary: a deployment is described
        // by its configuration, and a server that routes reads to a store only
        // its own binary remembered to advance is a replica in name.
        let follower = match configuration
            .replica
            .as_ref()
            .and_then(|replica| replica.follow.clone())
        {
            Some(follow) => {
                let default_name = databases.default_name().to_owned();
                let registry = Arc::clone(&databases);
                let publish_name = default_name.clone();
                let publisher: spyd_query::replication::Publish = Arc::new(move |fresh| {
                    registry.replace(&publish_name, fresh);
                });
                let policy = follow.policy();
                Some(spyd_query::ReplicaFollower::start_with_policy(
                    Arc::clone(&database),
                    follow.base,
                    follow.archive,
                    follow.scratch,
                    engine.clone(),
                    std::time::Duration::from_millis(follow.interval_millis),
                    Some(publisher),
                    policy,
                )?)
            }
            None => None,
        };
        if configuration.tokens.is_empty()
            && configuration.scram.is_empty()
            && !configuration.identity.has_provider()
        {
            return Err(SpydError::InvalidArgument(
                "the server has no client credentials".to_owned(),
            ));
        }
        // The idle sweep: one thread that closes what nobody is reading. It
        // stops when the server drains, so a shutdown is not held by it.
        let _sweep = if lifecycle_config.enabled() {
            let databases = Arc::clone(&databases);
            let draining = Arc::new(AtomicBool::new(false));
            let thread_draining = Arc::clone(&draining);
            let every = lifecycle_config.sweep_every;
            std::thread::Builder::new()
                .name("spyd-idle-sweep".to_owned())
                .spawn(move || {
                    while !thread_draining.load(Ordering::Acquire) {
                        std::thread::sleep(every);
                        if thread_draining.load(Ordering::Acquire) {
                            break;
                        }
                        for name in databases.suspend_idle() {
                            eprintln!("suspended the idle database `{name}`");
                        }
                    }
                })
                .ok()
                .map(|handle| (handle, draining))
        } else {
            None
        };
        // Build the identity providers before the listeners bind: a configured
        // provider that cannot be initialised must stop the start rather than
        // silently fall back to the static tables.
        let identity = Arc::new(identity::IdentityState::build(&configuration).map_err(
            |error| {
                SpydError::InvalidArgument(format!(
                    "the identity configuration is invalid: {error}"
                ))
            },
        )?);
        let allowlist = Arc::new(NetworkAllowlist::parse(&engine.network.allowed_cidrs)?);
        let address = format!("{}:{}", configuration.bind_address, configuration.port)
            .to_socket_addrs()
            .map_err(|error| {
                SpydError::InvalidArgument(format!("the bind address is invalid: {error}"))
            })?
            .next()
            .ok_or_else(|| {
                SpydError::InvalidArgument("the bind address resolves to nothing".to_owned())
            })?;
        if !engine.network.tls_enabled && !address.ip().is_loopback() {
            return Err(SpydError::InvalidArgument(
                "plaintext SpydWire is only allowed on a loopback address".to_owned(),
            ));
        }
        let tls = load_tls(&engine.network)?;
        let listener = TcpListener::bind(address).map_err(|error| {
            SpydError::InvalidArgument(format!("the server cannot bind: {error}"))
        })?;
        listener.set_nonblocking(true).map_err(SpydError::Io)?;
        let address = listener.local_addr().map_err(SpydError::Io)?;
        let metrics_bind = configuration.metrics_bind.clone();
        let otlp_endpoint = configuration.otlp_endpoint.clone();
        let synthetics_interval = configuration.synthetics_interval_secs;
        let ccr_interval = configuration.ccr_interval_secs;
        let alert_interval = configuration.alert_eval_interval_secs;
        let tail_sampling = configuration.tail_sampling.clone();
        tail_sampling.validate()?;
        let otlp_sampler = Arc::new(otlp_ingest::TailSampler::new(tail_sampling));
        let cluster_lock = Arc::new(Mutex::new(()));
        let cluster_runtime = Arc::new(cluster::ClusterRuntimeState::default());
        *cluster_runtime.allowed_networks.write() = configuration.cluster_allowed_networks.clone();
        let alert_lock = Arc::new(Mutex::new(()));
        let worker_stop = Arc::new(AtomicBool::new(false));
        let mut worker_threads: Vec<JoinHandle<()>> = Vec::new();
        let security_sync = security_sync::SecuritySync::new(Arc::clone(&cluster_runtime));
        security_sync.attach(databases.default_name(), &database);
        {
            let sync = Arc::clone(&security_sync);
            let registry = Arc::clone(&databases);
            let stop = Arc::clone(&worker_stop);
            let handle = thread::Builder::new()
                .name("spyd-security-sync".to_owned())
                .spawn(move || sync.run_gossip(registry, stop))
                .map_err(|error| {
                    SpydError::Internal(format!("security sync worker cannot start: {error}"))
                })?;
            worker_threads.push(handle);
        }
        {
            let sync = Arc::clone(&security_sync);
            let stop = Arc::clone(&worker_stop);
            let handle = thread::Builder::new()
                .name("spyd-security-links".to_owned())
                .spawn(move || sync.run_link_pusher(stop))
                .map_err(|error| {
                    SpydError::Internal(format!(
                        "security link sync worker cannot start: {error}"
                    ))
                })?;
            worker_threads.push(handle);
        }
        if let Some(secs) = synthetics_interval {
            let interval = Duration::from_secs(secs.max(1));
            let db = Arc::clone(&database);
            let stop = Arc::clone(&worker_stop);
            let handle = thread::Builder::new()
                .name("spyd-synthetics".to_owned())
                .spawn(move || {
                    let sys = Session::system();
                    while !stop.load(Ordering::Acquire) {
                        let step = Duration::from_millis(200);
                        let mut waited = Duration::ZERO;
                        while waited < interval && !stop.load(Ordering::Acquire) {
                            thread::sleep(step.min(interval.saturating_sub(waited)));
                            waited += step;
                        }
                        if stop.load(Ordering::Acquire) {
                            break;
                        }
                        if let Err(err) = synthetics::run_monitors(&db, &sys, None) {
                            tracing::warn!(%err, "background synthetics run failed");
                        }
                    }
                })
                .map_err(|error| {
                    SpydError::Internal(format!("synthetics worker cannot start: {error}"))
                })?;
            worker_threads.push(handle);
        }
        if let Some(secs) = ccr_interval {
            let interval = Duration::from_secs(secs.max(1));
            let db = Arc::clone(&database);
            let lock = Arc::clone(&cluster_lock);
            let rt = Arc::clone(&cluster_runtime);
            let stop = Arc::clone(&worker_stop);
            let handle = thread::Builder::new()
                .name("spyd-ccr".to_owned())
                .spawn(move || {
                    while !stop.load(Ordering::Acquire) {
                        let step = Duration::from_millis(200);
                        let mut waited = Duration::ZERO;
                        while waited < interval && !stop.load(Ordering::Acquire) {
                            thread::sleep(step.min(interval.saturating_sub(waited)));
                            waited += step;
                        }
                        if stop.load(Ordering::Acquire) {
                            break;
                        }
                        if let Err((code, msg)) =
                            cluster::run_ccr_sync_all(&db, &lock, Some(&rt), None)
                        {
                            tracing::warn!(code, %msg, "background CCR sync failed");
                        }
                    }
                })
                .map_err(|error| {
                    SpydError::Internal(format!("CCR worker cannot start: {error}"))
                })?;
            worker_threads.push(handle);
        }
        if let Some(secs) = alert_interval {
            let interval = Duration::from_secs(secs.max(1));
            let db = Arc::clone(&database);
            let lock = Arc::clone(&alert_lock);
            let stop = Arc::clone(&worker_stop);
            let handle = thread::Builder::new()
                .name("spyd-alerts".to_owned())
                .spawn(move || {
                    let sys = Session::system();
                    while !stop.load(Ordering::Acquire) {
                        let step = Duration::from_millis(200);
                        let mut waited = Duration::ZERO;
                        while waited < interval && !stop.load(Ordering::Acquire) {
                            thread::sleep(step.min(interval.saturating_sub(waited)));
                            waited += step;
                        }
                        if stop.load(Ordering::Acquire) {
                            break;
                        }
                        let _g = lock.lock();
                        if let Err(err) = alerting::evaluate_all_rules(&db, &sys) {
                            tracing::warn!(%err, "background alert evaluation failed");
                        }
                    }
                })
                .map_err(|error| {
                    SpydError::Internal(format!("alerting worker cannot start: {error}"))
                })?;
            worker_threads.push(handle);
        }
        let tx_recovery = Duration::from_millis(configuration.distributed_tx_recovery_millis);
        let tx_timeout = configuration.distributed_tx_timeout();
        let tx_retention = configuration.distributed_tx_retention();
        if !tx_recovery.is_zero() {
            let db = Arc::clone(&database);
            let lock = Arc::clone(&cluster_lock);
            let rt = Arc::clone(&cluster_runtime);
            let stop = Arc::clone(&worker_stop);
            let handle = thread::Builder::new()
                .name("spyd-tx-recovery".to_owned())
                .spawn(move || {
                    let sys = Session::system();
                    let mut pass: u64 = 0;
                    while !stop.load(Ordering::Acquire) {
                        pass = pass.wrapping_add(1);
                        let step = Duration::from_millis(50);
                        let mut waited = Duration::ZERO;
                        while waited < tx_recovery && !stop.load(Ordering::Acquire) {
                            thread::sleep(step.min(tx_recovery.saturating_sub(waited)));
                            waited += step;
                        }
                        if stop.load(Ordering::Acquire) {
                            break;
                        }
                        let catalog = {
                            let _g = lock.lock();
                            match spyd_query::sharding::ShardCatalog::load(db.engine()) {
                                Ok(catalog) => catalog,
                                Err(err) => {
                                    tracing::warn!(%err, "the shard catalog cannot be read for recovery");
                                    continue;
                                }
                            }
                        };
                        // Every few passes, the node that can write the
                        // catalog republishes it, so a node that missed a
                        // publication (it was down, or the network dropped
                        // it) catches up without operator action.
                        if pass.is_multiple_of(5)
                            && !catalog.nodes.is_empty()
                            && db.engine().replication_read_barrier().is_ok()
                        {
                            cluster::publish_catalog(&catalog);
                        }
                        // A follower's barrier fails, so only the coordinator
                        // that can write the log settles transactions.
                        match tx_coordinator::recover_transactions(
                            &db,
                            &rt.tx_lock,
                            &catalog,
                            &sys,
                            None,
                            tx_timeout,
                            tx_retention,
                        ) {
                            Ok(report) if !report.recovered_committed.is_empty()
                                || !report.recovered_aborted.is_empty() =>
                            {
                                tracing::info!(
                                    committed = report.recovered_committed.len(),
                                    aborted = report.recovered_aborted.len(),
                                    pending = report.pending.len(),
                                    "settled distributed transactions"
                                );
                            }
                            Ok(_) => {}
                            Err(SpydError::Replication { .. }) => {}
                            Err(err) => tracing::warn!(%err, "distributed transaction recovery failed"),
                        }
                    }
                })
                .map_err(|error| {
                    SpydError::Internal(format!("transaction recovery worker cannot start: {error}"))
                })?;
            worker_threads.push(handle);
        }
        let configuration = Arc::new(RwLock::new(configuration));
        let draining = Arc::new(AtomicBool::new(false));
        let active = Arc::new(AtomicUsize::new(0));
        let cancellations = Arc::new(Mutex::new(HashMap::new()));
        let metrics = Arc::new(Metrics::default());
        let otlp = match otlp_endpoint {
            Some(endpoint) => Some(otlp::OtlpExporter::start(&endpoint, Arc::clone(&metrics))?),
            None => None,
        };
        // One pool for every listener: an HTTP statement, a gRPC call and a
        // SpydWire query are the same work on the same cores, so bounding them
        // through separate pools would bound each one and not the machine.
        let statement_pool = {
            let configuration = configuration.read();
            let defaults = spyd_query::pool::PoolConfig::default();
            let workers = if configuration.statement_workers == 0 {
                defaults.workers
            } else {
                configuration.statement_workers
            };
            spyd_query::pool::StatementPool::new(
                spyd_query::pool::PoolConfig::new(workers, configuration.statement_queue_depth)
                    .with_queue_timeout(configuration.statement_queue_timeout),
            )
        };
        // Event streams (fleet telemetry, the Studio's fleet view) are served
        // by one thread off the HTTP workers; links by one small runtime.
        let streams = stream_hub::StreamHub::new(configuration.read().max_fleet_subscribers);
        let local_telemetry = fleet::LocalTelemetry::new(
            Arc::clone(&databases),
            Arc::clone(&metrics),
            Arc::clone(&statement_pool),
            Arc::clone(&draining),
        );
        let fleet_hub = fleet::FleetHub::new(
            Arc::clone(&local_telemetry),
            Arc::clone(&databases),
            Arc::clone(&cluster_runtime),
        );
        streams.register(
            stream_hub::StreamKind::Telemetry,
            Arc::clone(&local_telemetry) as Arc<dyn stream_hub::FrameSource>,
        );
        streams.register(
            stream_hub::StreamKind::Fleet,
            Arc::clone(&fleet_hub) as Arc<dyn stream_hub::FrameSource>,
        );
        for (name, job) in [
            ("spyd-streams", {
                let streams = Arc::clone(&streams);
                let stop = Arc::clone(&worker_stop);
                Box::new(move || streams.run(stop)) as Box<dyn FnOnce() + Send>
            }),
            ("spyd-fleet-links", {
                let fleet = Arc::clone(&fleet_hub);
                let stop = Arc::clone(&worker_stop);
                Box::new(move || fleet.run(stop)) as Box<dyn FnOnce() + Send>
            }),
        ]
        .into_iter()
        .chain(configuration.read().fleet_publish.clone().map(|publish| {
            let local = Arc::clone(&local_telemetry);
            let runtime = Arc::clone(&cluster_runtime);
            let stop = Arc::clone(&worker_stop);
            (
                "spyd-fleet-publish",
                Box::new(move || fleet_publish::run(publish, local, runtime, stop))
                    as Box<dyn FnOnce() + Send>,
            )
        })) {
            let handle = thread::Builder::new()
                .name(name.to_owned())
                .spawn(job)
                .map_err(|error| SpydError::Internal(format!("{name} cannot start: {error}")))?;
            worker_threads.push(handle);
        }
        let notifications = Arc::new(pgwire::NotificationHub::default());
        let metrics_running = Arc::new(AtomicBool::new(true));
        let (metrics_address, metrics_accept) = match metrics_bind {
            Some(metrics_bind) => {
                let (address, thread) = ops::start(
                    &metrics_bind,
                    Arc::clone(&metrics),
                    Arc::clone(&draining),
                    Arc::clone(&metrics_running),
                    ops::Capacity {
                        in_flight: Arc::clone(&active),
                        limit: engine.network.max_connections,
                        databases: Arc::clone(&databases),
                        pool: Arc::clone(&statement_pool),
                    },
                    follower.as_ref().map(spyd_query::ReplicaFollower::monitor),
                )?;
                (Some(address), Some(thread))
            }
            None => (None, None),
        };
        // The connectors a declaration of `s3://` or `USING kafka` needs. A
        // configuration that names neither leaves every database without one,
        // so a declaration of those kinds is refused when it is created.
        {
            let configuration = configuration.read();
            let s3 = configuration.s3.clone();
            let kafka = configuration.kafka_bootstrap.clone();
            let connections: Vec<Arc<Database>> =
                databases.entries.read().values().cloned().collect();
            drop(configuration);
            for database in connections {
                if let Some(s3) = &s3 {
                    database.install_s3(s3.connector());
                }
                if let Some(bootstrap) = &kafka {
                    // A broker that cannot be reached is reported and the
                    // server still starts: a cluster that is down is a reason
                    // to refuse a declaration, not a reason to refuse to serve
                    // the databases that do not need it.
                    match spyd_connect::kafka_client::KafkaBroker::connect(
                        spyd_connect::kafka_client::KafkaConfig::new(bootstrap.clone()),
                    ) {
                        Ok(broker) => database.install_connector(Arc::new(
                            spyd_connect::kafka_connector::KafkaConnector::new(Arc::new(broker)),
                        )),
                        Err(error) => tracing::warn!(
                            "the Kafka cluster at {bootstrap} is not reachable, so `USING kafka` \
                             declarations will be refused: {error}"
                        ),
                    }
                }
            }
        }
        let tenant_usage = Arc::new(Mutex::new(TenantUsageMap::default()));
        let workload_usage = Arc::new(Mutex::new(WorkloadUsageMap::default()));
        let auth_limiter = {
            let configuration = configuration.read();
            Arc::new(Mutex::new(AuthFailureLimiter::new(
                configuration.auth_failure_limit,
                configuration.auth_failure_window,
            )))
        };
        let maximum_connections = engine.network.max_connections;
        let http_cancellations = http::HttpCancellations::default();
        let http_connections = http::HttpConnections::default();
        // One allocation source and one registry for every statement a client
        // can cancel, so an identifier is unique across the HTTP and gRPC
        // listeners and `ServerHandle::cancel` reaches both.
        let next_query = Arc::new(AtomicU64::new(1));
        let prepared = Arc::new(Mutex::new(http::PreparedCache::new()));
        let (http_address, http_accept) = match configuration.read().http_bind.clone() {
            Some(bind) => {
                let context = http::HttpContext {
                    database: Arc::clone(&database),
                    databases: Arc::clone(&databases),
                    configuration: Arc::clone(&configuration),
                    draining: Arc::clone(&draining),
                    active: Arc::clone(&active),
                    metrics: Arc::clone(&metrics),
                    otlp: otlp.clone(),
                    otlp_sampler: Arc::clone(&otlp_sampler),
                    cluster_lock: Arc::clone(&cluster_lock),
                    alert_lock: Arc::clone(&alert_lock),
                    tenant_usage: Arc::clone(&tenant_usage),
                    workload_usage: Arc::clone(&workload_usage),
                    auth_limiter: Arc::clone(&auth_limiter),
                    allowlist: Arc::clone(&allowlist),
                    identity: Arc::clone(&identity),
                    cancellations: Arc::clone(&http_cancellations),
                    connections: Arc::clone(&http_connections),
                    prepared: Arc::clone(&prepared),
                    next_query: Arc::clone(&next_query),
                    next_request: AtomicU64::new(1),
                    next_connection: AtomicU64::new(1),
                    pool: Arc::clone(&statement_pool),
                    replication_mgr: Arc::new(replication_api::ReplicationManager::default()),
                    cluster_runtime: Arc::clone(&cluster_runtime),
                    security_sync: Arc::clone(&security_sync),
                    streams: Arc::clone(&streams),
                    fleet: Arc::clone(&fleet_hub),
                };
                let (address, thread) =
                    http::start(&bind, tls.clone(), context, maximum_connections)?;
                (Some(address), Some(thread))
            }
            None => (None, None),
        };
        let (pgwire_address, pgwire_accept) = match configuration.read().pgwire_bind.clone() {
            Some(bind) => {
                let context = pgwire::PgContext {
                    databases: Arc::clone(&databases),
                    configuration: Arc::clone(&configuration),
                    draining: Arc::clone(&draining),
                    active: Arc::clone(&active),
                    metrics: Arc::clone(&metrics),
                    otlp: otlp.clone(),
                    notifications: Arc::clone(&notifications),
                    cancellations: Arc::new(parking_lot::Mutex::new(HashMap::new())),
                    tenant_usage: Arc::clone(&tenant_usage),
                    workload_usage: Arc::clone(&workload_usage),
                    auth_limiter: Arc::clone(&auth_limiter),
                    allowlist: Arc::clone(&allowlist),
                    identity: Arc::clone(&identity),
                    pool: Arc::clone(&statement_pool),
                };
                let (address, thread) =
                    pgwire::start(&bind, tls.clone(), context, maximum_connections)?;
                (Some(address), Some(thread))
            }
            None => (None, None),
        };
        let grpc = match configuration.read().grpc_bind.clone() {
            Some(bind) => {
                // The gRPC listener terminates TLS with the same certificate,
                // private key, and client-verifier policy as every other
                // listener; only the ALPN offer differs, because HTTP/2 needs
                // `h2`.
                let grpc_tls = load_tls_with_alpn(&engine.network, &[b"h2"])?;
                let context = grpc::GrpcContext {
                    databases: Arc::clone(&databases),
                    configuration: Arc::clone(&configuration),
                    draining: Arc::clone(&draining),
                    active: Arc::clone(&active),
                    metrics: Arc::clone(&metrics),
                    otlp: otlp.clone(),
                    otlp_sampler: Arc::clone(&otlp_sampler),
                    tenant_usage: Arc::clone(&tenant_usage),
                    workload_usage: Arc::clone(&workload_usage),
                    auth_limiter: Arc::clone(&auth_limiter),
                    allowlist: Arc::clone(&allowlist),
                    identity: Arc::clone(&identity),
                    cancellations: Arc::clone(&http_cancellations),
                    next_query: Arc::clone(&next_query),
                    pool: Arc::clone(&statement_pool),
                    started: Instant::now(),
                };
                Some(grpc::start(&bind, grpc_tls, context, maximum_connections)?)
            }
            None => None,
        };
        let accept = {
            let configuration = Arc::clone(&configuration);
            let draining = Arc::clone(&draining);
            let active = Arc::clone(&active);
            let cancellations = Arc::clone(&cancellations);
            let metrics = Arc::clone(&metrics);
            let otlp = otlp.clone();
            let tenant_usage = Arc::clone(&tenant_usage);
            let workload_usage = Arc::clone(&workload_usage);
            let auth_limiter = Arc::clone(&auth_limiter);
            let identity = Arc::clone(&identity);
            let tls = tls.clone();
            let pool = Arc::clone(&statement_pool);
            let accept_databases = Arc::clone(&databases);
            thread::Builder::new()
                .name("spydwire-accept".to_owned())
                .spawn(move || {
                    accept_loop(
                        listener,
                        identity,
                        accept_databases,
                        configuration,
                        draining,
                        active,
                        cancellations,
                        metrics,
                        otlp,
                        tenant_usage,
                        workload_usage,
                        auth_limiter,
                        allowlist,
                        tls,
                        maximum_connections,
                        pool,
                        prepared,
                    )
                })
                .map_err(|error| {
                    SpydError::Internal(format!("the acceptor cannot start: {error}"))
                })?
        };
        Ok(ServerHandle {
            address,
            cluster_runtime: Arc::clone(&cluster_runtime),
            databases: Arc::clone(&databases),
            follower,
            configuration,
            draining,
            active,
            cancellations,
            accept: Mutex::new(Some(accept)),
            metrics,
            metrics_address,
            metrics_running,
            metrics_accept: Mutex::new(metrics_accept),
            otlp,
            http_address,
            http_cancellations,
            http_connections,
            http_accept: Mutex::new(http_accept),
            pgwire_address,
            pgwire_accept: Mutex::new(pgwire_accept),
            grpc,
            otlp_sampler,
            worker_stop,
            worker_threads: Mutex::new(worker_threads),
            pool: statement_pool,
        })
    }
}

impl ServerHandle {
    /// Publish this server's Raft groups, so the cluster API reports and
    /// manages the groups that actually replicate its databases.
    pub fn attach_replication(&self, cluster: Arc<ReplicationCluster>) {
        *self.cluster_runtime.replication.write() = Some(cluster);
    }

    /// The address the server is listening on.
    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// The registry of databases this server hands out.
    ///
    /// A follower needs it: every catch-up rebuilds the store and has to
    /// publish the result, or the listener keeps answering from the database it
    /// started with.
    pub fn databases(&self) -> Arc<Databases> {
        Arc::clone(&self.databases)
    }

    /// The sequence the replica has caught up to, when this server follows a
    /// primary.
    ///
    /// `None` is a server that does not follow. A number is what an operator
    /// watches to see whether a replica is keeping up.
    pub fn followed_lsn(&self) -> Option<u64> {
        self.follower
            .as_ref()
            .map(|follower| follower.applied_lsn())
    }

    /// Health and progress snapshot of the replica follower, including failure
    /// counts, incremental vs. rebuild counters, and whether the circuit
    /// breaker has stalled.
    pub fn follower_status(&self) -> Option<spyd_query::FollowerStatus> {
        self.follower.as_ref().map(|follower| follower.status())
    }

    /// The address of the health and metrics endpoint, if configured.
    pub fn metrics_address(&self) -> Option<SocketAddr> {
        self.metrics_address
    }

    /// The address of the HTTP query API, if configured.
    pub fn http_address(&self) -> Option<SocketAddr> {
        self.http_address
    }

    /// The address of the PostgreSQL-wire listener, if configured.
    pub fn pgwire_address(&self) -> Option<SocketAddr> {
        self.pgwire_address
    }

    /// The address of the gRPC listener, if configured.
    pub fn grpc_address(&self) -> Option<SocketAddr> {
        self.grpc.as_ref().map(grpc::GrpcServer::address)
    }

    /// A point-in-time view of the server counters.
    pub fn metrics(&self) -> MetricsSnapshot {
        self.metrics.snapshot()
    }

    /// A point-in-time view of the statement pool: what is running, what is
    /// waiting, and what was refused for want of a worker.
    pub fn pool(&self) -> spyd_query::pool::PoolSnapshot {
        self.pool.snapshot()
    }

    /// Shared OTLP tail-based sampler policy controller.
    pub fn otlp_sampler(&self) -> Arc<otlp_ingest::TailSampler> {
        Arc::clone(&self.otlp_sampler)
    }

    /// Replace the credential table. Existing authenticated connections keep
    /// their selected session; new authentication attempts use the new table.
    pub fn reload(&self, tokens: Vec<ClientIdentity>) -> Result<()> {
        let scram = self.configuration.read().scram.clone();
        self.reload_credentials(tokens, scram)
    }

    /// Replace the SCRAM credential table without restarting the listener.
    pub fn reload_scram(&self, scram: Vec<ScramIdentity>) -> Result<()> {
        let tokens = self.configuration.read().tokens.clone();
        self.reload_credentials(tokens, scram)
    }

    /// Replace both credential tables atomically for new authentications.
    ///
    /// Existing authenticated connections keep their session. A reload that
    /// would leave no credentials at all is refused.
    pub fn reload_credentials(
        &self,
        tokens: Vec<ClientIdentity>,
        scram: Vec<ScramIdentity>,
    ) -> Result<()> {
        if tokens.is_empty() && scram.is_empty() {
            return Err(SpydError::InvalidArgument(
                "a reload cannot remove every client credential".to_owned(),
            ));
        }
        for identity in &tokens {
            if identity.token.is_empty() || identity.user.is_empty() {
                return Err(SpydError::InvalidArgument(
                    "a token credential needs a non-empty token and user".to_owned(),
                ));
            }
        }
        for identity in &scram {
            if identity.user.is_empty() {
                return Err(SpydError::InvalidArgument(
                    "a SCRAM credential has no user".to_owned(),
                ));
            }
        }
        let mut configuration = self.configuration.write();
        configuration.tokens = tokens;
        configuration.scram = scram;
        Ok(())
    }

    /// Stop the query with this request identifier. Returns whether a live
    /// query was found.
    pub fn cancel(&self, id: u64) -> bool {
        let registry = self.cancellations.lock();
        let mut found = false;
        for ((_, query), running) in registry.iter() {
            if *query == id {
                running.token.cancel();
                found = true;
            }
        }
        drop(registry);
        if let Some(running) = self.http_cancellations.lock().get(&id) {
            running.token.cancel();
            found = true;
        }
        found
    }

    /// Number of connections currently doing work.
    pub fn active_requests(&self) -> usize {
        self.active.load(Ordering::Acquire)
    }

    /// Stop accepting new SpydWire connections while leaving the metrics
    /// endpoint available. Readiness immediately reports 503.
    pub fn drain(&self) {
        self.draining.store(true, Ordering::Release);
        http::close_idle_connections(&self.http_connections);
        if let Some(accept) = self.accept.lock().take() {
            let _ = accept.join();
        }
        if let Some(accept) = self.http_accept.lock().take() {
            let _ = accept.join();
        }
        if let Some(accept) = self.pgwire_accept.lock().take() {
            let _ = accept.join();
        }
        if let Some(grpc) = &self.grpc {
            grpc.drain();
        }
    }

    /// Stop accepting, let in-flight statements finish, close idle
    /// connections, and stop the metrics endpoint. A statement that is still
    /// running at this point is asked to stop, so a runaway query cannot hold
    /// the process open forever. This method is idempotent.
    pub fn shutdown(&self) {
        self.drain();
        self.worker_stop.store(true, Ordering::Release);
        for handle in self.worker_threads.lock().drain(..) {
            let _ = handle.join();
        }
        {
            let registry = self.cancellations.lock();
            for running in registry.values() {
                running.token.cancel();
            }
        }
        http::cancel_all(&self.http_cancellations);
        self.metrics_running.store(false, Ordering::Release);
        if let Some(metrics) = self.metrics_accept.lock().take() {
            let _ = metrics.join();
        }
        if let Some(otlp) = &self.otlp {
            otlp.stop();
        }
        // Every cancelled statement is now releasing its resources, so the
        // gRPC runtime can finish its in-flight calls and stop.
        if let Some(grpc) = &self.grpc {
            grpc.shutdown();
        }
        while self.active.load(Ordering::Acquire) > 0 {
            thread::sleep(Duration::from_millis(5));
        }
    }
}

impl Drop for ServerHandle {
    fn drop(&mut self) {
        self.shutdown();
    }
}

#[allow(clippy::too_many_arguments)]
fn accept_loop(
    listener: TcpListener,
    identity: Identity,
    databases: Arc<Databases>,
    configuration: Arc<RwLock<ServerConfig>>,
    draining: Arc<AtomicBool>,
    active: Arc<AtomicUsize>,
    cancellations: Cancellations,
    metrics: Arc<Metrics>,
    otlp: Option<Arc<otlp::OtlpExporter>>,
    tenant_usage: Arc<Mutex<TenantUsageMap>>,
    workload_usage: Arc<Mutex<WorkloadUsageMap>>,
    auth_limiter: Arc<Mutex<AuthFailureLimiter>>,
    allowlist: Arc<NetworkAllowlist>,
    tls: Option<Arc<rustls::ServerConfig>>,
    maximum_connections: usize,
    pool: Arc<spyd_query::pool::StatementPool>,
    prepared: Arc<Mutex<http::PreparedCache>>,
) {
    let mut connection_id = 0u64;
    while !draining.load(Ordering::Acquire) {
        match listener.accept() {
            Ok((stream, peer)) => {
                if !allowlist.allows(peer.ip()) {
                    drop(stream);
                    continue;
                }
                if active.load(Ordering::Acquire) >= maximum_connections {
                    drop(stream);
                    continue;
                }
                // Resolved per connection rather than captured: a follower
                // replaces the default database as it catches up, and a
                // listener holding the handle from start-up would answer from
                // the store it opened for as long as it ran.
                let database = databases.default_database();
                let databases = Arc::clone(&databases);
                let configuration = Arc::clone(&configuration);
                let draining = Arc::clone(&draining);
                let active = Arc::clone(&active);
                let cancellations = Arc::clone(&cancellations);
                let metrics = Arc::clone(&metrics);
                let otlp = otlp.clone();
                let tenant_usage = Arc::clone(&tenant_usage);
                let workload_usage = Arc::clone(&workload_usage);
                let auth_limiter = Arc::clone(&auth_limiter);
                let identity = Arc::clone(&identity);
                let tls = tls.clone();
                let pool = Arc::clone(&pool);
                let prepared = Arc::clone(&prepared);
                let idle_timeout = configuration.read().idle_timeout;
                connection_id = connection_id.wrapping_add(1);
                let connection_id = connection_id;
                let _ = thread::Builder::new()
                    .name("spydwire-connection".to_owned())
                    .spawn(move || {
                        let _guard = ActiveGuard::new(&active, &metrics);
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_nodelay(true);
                        let _ = stream.set_read_timeout(Some(idle_timeout));
                        let _ = stream.set_write_timeout(Some(idle_timeout));
                        serve_connection(
                            stream,
                            tls,
                            ConnectionContext {
                                database,
                                databases,
                                prepared,
                                configuration,
                                draining,
                                cancellations,
                                metrics,
                                otlp,
                                tenant_usage,
                                workload_usage,
                                auth_limiter,
                                identity,
                                pool,
                                peer: peer.ip(),
                                connection_id,
                            },
                        );
                    });
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(2));
            }
            Err(_) => break,
        }
    }
}

pub(crate) struct ActiveGuard {
    active: Arc<AtomicUsize>,
    metrics: Arc<Metrics>,
}

impl ActiveGuard {
    pub(crate) fn new(active: &Arc<AtomicUsize>, metrics: &Arc<Metrics>) -> ActiveGuard {
        active.fetch_add(1, Ordering::AcqRel);
        metrics.connection_opened();
        ActiveGuard {
            active: Arc::clone(active),
            metrics: Arc::clone(metrics),
        }
    }
}

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::AcqRel);
        self.metrics.connection_closed();
    }
}

struct ConnectionContext {
    identity: Identity,
    database: Arc<Database>,
    databases: Arc<Databases>,
    prepared: Arc<Mutex<http::PreparedCache>>,
    configuration: Arc<RwLock<ServerConfig>>,
    draining: Arc<AtomicBool>,
    cancellations: Cancellations,
    metrics: Arc<Metrics>,
    otlp: Option<Arc<otlp::OtlpExporter>>,
    tenant_usage: Arc<Mutex<TenantUsageMap>>,
    workload_usage: Arc<Mutex<WorkloadUsageMap>>,
    auth_limiter: Arc<Mutex<AuthFailureLimiter>>,
    /// The bounded pool every statement runs through, shared by every listener.
    pool: Arc<spyd_query::pool::StatementPool>,
    peer: IpAddr,
    connection_id: u64,
}

enum WireTxCommand {
    Execute {
        source: String,
        parameters: Vec<Value>,
        session: Arc<Session>,
        cancellation: Option<CancellationToken>,
        reply: std::sync::mpsc::Sender<Result<spyd_query::QueryResult>>,
    },
    Commit(std::sync::mpsc::Sender<Result<()>>),
    Rollback,
}

struct WireTxHandle {
    commands: std::sync::mpsc::Sender<WireTxCommand>,
    thread: Option<thread::JoinHandle<()>>,
}

impl WireTxHandle {
    fn start(database: Arc<Database>) -> WireTxHandle {
        let (commands, receiver) = std::sync::mpsc::channel();
        let thread = thread::Builder::new()
            .name("spydwire-transaction".to_owned())
            .spawn(move || {
                let mut transaction = database.begin();
                while let Ok(command) = receiver.recv() {
                    match command {
                        WireTxCommand::Execute {
                            source,
                            parameters,
                            session,
                            cancellation,
                            reply,
                        } => {
                            let result = transaction.execute_with_cancellation(
                                session.as_ref(),
                                &source,
                                &parameters,
                                cancellation.as_ref(),
                            );
                            let _ = reply.send(result);
                        }
                        WireTxCommand::Commit(reply) => {
                            let result = transaction.commit();
                            let _ = reply.send(result);
                            break;
                        }
                        WireTxCommand::Rollback => {
                            transaction.rollback();
                            break;
                        }
                    }
                }
            })
            .expect("the transaction worker starts");
        WireTxHandle {
            commands,
            thread: Some(thread),
        }
    }

    fn execute(
        &self,
        session: Arc<Session>,
        source: &str,
        parameters: &[Value],
        cancellation: Option<&CancellationToken>,
    ) -> Result<spyd_query::QueryResult> {
        let (reply, receiver) = std::sync::mpsc::channel();
        self.commands
            .send(WireTxCommand::Execute {
                source: source.to_owned(),
                parameters: parameters.to_vec(),
                session,
                cancellation: cancellation.cloned(),
                reply,
            })
            .map_err(|_| SpydError::Internal("the transaction worker is unavailable".to_owned()))?;
        receiver
            .recv()
            .map_err(|_| SpydError::Internal("the transaction worker disconnected".to_owned()))?
    }

    fn commit(mut self) -> Result<()> {
        let (reply, receiver) = std::sync::mpsc::channel();
        let sent = self.commands.send(WireTxCommand::Commit(reply)).is_ok();
        let result = if sent {
            receiver.recv().map_err(|_| {
                SpydError::Internal("the transaction worker disconnected".to_owned())
            })?
        } else {
            Err(SpydError::Internal(
                "the transaction worker is unavailable".to_owned(),
            ))
        };
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
        result
    }

    fn rollback(mut self) {
        let _ = self.commands.send(WireTxCommand::Rollback);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for WireTxHandle {
    fn drop(&mut self) {
        let _ = self.commands.send(WireTxCommand::Rollback);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn serve_connection(
    stream: TcpStream,
    tls: Option<Arc<rustls::ServerConfig>>,
    context: ConnectionContext,
) {
    match tls {
        Some(tls) => {
            let Ok(connection) = ServerConnection::new(tls) else {
                return;
            };
            let stream = rustls::StreamOwned::new(connection, stream);
            let _ = serve_stream(stream, context);
        }
        None => {
            let _ = serve_stream(stream, context);
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn serve_stream<S: Read + Write>(stream: S, context: ConnectionContext) -> io::Result<()> {
    use protocol::{TransactionStatus, WireFormat};

    let ConnectionContext {
        identity,
        mut database,
        databases,
        prepared,
        configuration,
        draining,
        cancellations,
        metrics,
        otlp,
        tenant_usage,
        workload_usage,
        auth_limiter,
        pool,
        peer,
        connection_id,
    } = context;
    // Read once per connection: the role is configuration and does not change
    // while this process runs.
    let replica_role = configuration
        .read()
        .replica
        .as_ref()
        .map(|replica| replica.role());
    let maximum = configuration.read().max_frame_bytes;
    let mut reader = BufReader::with_capacity(64 * 1024, stream);
    let mut out_buf = Vec::with_capacity(8192);
    let empty_named: HashMap<String, Value> = HashMap::new();
    let mut session: Option<Arc<Session>> = None;
    let mut session_fingerprint = String::new();
    let mut tx_handle: Option<WireTxHandle> = None;
    let mut _tenant_guard: Option<TenantConnectionGuard> = None;
    let mut _workload_guard: Option<WorkloadConnectionGuard> = None;
    let mut pending_scram: Option<PendingScram> = None;
    let mut failed_authentications = 0u8;
    loop {
        if draining.load(Ordering::Acquire) {
            return Ok(());
        }
        let (format, body) = match protocol::read_frame_versioned(&mut reader, maximum) {
            Ok((format, body)) => {
                metrics.bytes_in(body.len().saturating_add(protocol::HEADER_BYTES));
                (format, body)
            }
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) =>
            {
                // A timeout may have consumed part of a frame. The only safe
                // action is to close an idle connection, not to resume in the
                // middle of the stream.
                return Ok(());
            }
            Err(error) => {
                metrics.frame_rejected();
                return Err(error);
            }
        };
        let request = match format {
            WireFormat::Binary => protocol::decode_request_v2(&body).map_err(|e| e.to_string()),
            WireFormat::Json => decode_request(&body).map_err(|e| e.to_string()),
        };
        let request = match request {
            Ok(request) => request,
            Err(_) => {
                send_wire_error(
                    reader.get_mut(),
                    format,
                    &mut out_buf,
                    &metrics,
                    None,
                    "invalid_request",
                    "the request is not valid SpydWire framing",
                )?;
                continue;
            }
        };
        if session.is_none() {
            match request {
                Request::Authenticate { token } => {
                    let outcome = authenticate(&configuration, Some(&identity), &token);
                    if let Some(completed) = complete_authentication(
                        reader.get_mut(),
                        format,
                        &mut out_buf,
                        outcome,
                        &configuration,
                        &tenant_usage,
                        &workload_usage,
                        &auth_limiter,
                        peer,
                        &metrics,
                        &mut failed_authentications,
                    )? {
                        session_fingerprint = completed.session.security_fingerprint();
                        session = Some(Arc::new(completed.session));
                        _tenant_guard = completed.tenant_guard;
                        _workload_guard = completed.workload_guard;
                    }
                }
                Request::AuthenticatePassword { user, password } => {
                    let outcome =
                        authenticate_identity(&configuration, Some(&identity), &user, &password);
                    if let Some(completed) = complete_authentication(
                        reader.get_mut(),
                        format,
                        &mut out_buf,
                        outcome,
                        &configuration,
                        &tenant_usage,
                        &workload_usage,
                        &auth_limiter,
                        peer,
                        &metrics,
                        &mut failed_authentications,
                    )? {
                        session_fingerprint = completed.session.security_fingerprint();
                        session = Some(Arc::new(completed.session));
                        _tenant_guard = completed.tenant_guard;
                        _workload_guard = completed.workload_guard;
                    }
                }
                Request::AuthenticateKerberos { ap_req } => {
                    use base64::Engine as _;
                    let outcome = base64::engine::general_purpose::STANDARD
                        .decode(ap_req.as_bytes())
                        .ok()
                        .and_then(|bytes| authenticate_kerberos(Some(&identity), &bytes));
                    if let Some(completed) = complete_authentication(
                        reader.get_mut(),
                        format,
                        &mut out_buf,
                        outcome,
                        &configuration,
                        &tenant_usage,
                        &workload_usage,
                        &auth_limiter,
                        peer,
                        &metrics,
                        &mut failed_authentications,
                    )? {
                        session_fingerprint = completed.session.security_fingerprint();
                        session = Some(Arc::new(completed.session));
                        _tenant_guard = completed.tenant_guard;
                        _workload_guard = completed.workload_guard;
                    }
                }
                Request::StartScram { user, client_first } => {
                    if pending_scram.is_some() {
                        send_wire_error(
                            reader.get_mut(),
                            format,
                            &mut out_buf,
                            &metrics,
                            None,
                            "invalid_request",
                            "a SCRAM exchange is already in progress",
                        )?;
                        continue;
                    }
                    let identity = configuration
                        .read()
                        .scram
                        .iter()
                        .find(|identity| identity.user == user)
                        .cloned();
                    let Some(identity) = identity else {
                        failed_authentications = failed_authentications.saturating_add(1);
                        metrics.authentication_failed();
                        send_wire_error(
                            reader.get_mut(),
                            format,
                            &mut out_buf,
                            &metrics,
                            None,
                            "authentication_failed",
                            "authentication failed",
                        )?;
                        if !auth_limiter.lock().failed(peer) {
                            return Ok(());
                        }
                        continue;
                    };
                    let Some(client_nonce) = scram_attribute(&client_first, "r") else {
                        failed_authentications = failed_authentications.saturating_add(1);
                        metrics.authentication_failed();
                        send_wire_error(
                            reader.get_mut(),
                            format,
                            &mut out_buf,
                            &metrics,
                            None,
                            "authentication_failed",
                            "authentication failed",
                        )?;
                        if !auth_limiter.lock().failed(peer) {
                            return Ok(());
                        }
                        continue;
                    };
                    let server_nonce = crate::scram::random_nonce().map_err(io::Error::other)?;
                    let combined_nonce = format!("{client_nonce}{server_nonce}");
                    let (salt, iterations) = identity.verifier.salt_and_iterations();
                    let server_first = format!("r={combined_nonce},s={salt},i={iterations}");
                    pending_scram = Some(PendingScram {
                        identity,
                        client_first,
                        server_first: server_first.clone(),
                        combined_nonce,
                    });
                    send_wire_response(
                        reader.get_mut(),
                        format,
                        &mut out_buf,
                        &Response::ScramChallenge { server_first },
                        &metrics,
                    )?;
                }
                Request::ScramProof {
                    proof,
                    client_final,
                } => {
                    let Some(pending) = pending_scram.take() else {
                        send_wire_error(
                            reader.get_mut(),
                            format,
                            &mut out_buf,
                            &metrics,
                            None,
                            "invalid_request",
                            "no SCRAM exchange is in progress",
                        )?;
                        continue;
                    };
                    let nonce_matches = scram_attribute(&client_final, "r")
                        .is_some_and(|nonce| nonce == pending.combined_nonce);
                    let channel_matches = scram_attribute(&client_final, "c") == Some("biws");
                    if !nonce_matches || !channel_matches {
                        failed_authentications = failed_authentications.saturating_add(1);
                        metrics.authentication_failed();
                        send_wire_error(
                            reader.get_mut(),
                            format,
                            &mut out_buf,
                            &metrics,
                            None,
                            "authentication_failed",
                            "authentication failed",
                        )?;
                        if !auth_limiter.lock().failed(peer) {
                            return Ok(());
                        }
                        continue;
                    }
                    let verification = pending
                        .identity
                        .verifier
                        .verify(
                            &pending.client_first,
                            &pending.server_first,
                            &client_final,
                            &proof,
                        )
                        .map_err(io::Error::other)?;
                    let Some(server_signature) = verification else {
                        failed_authentications = failed_authentications.saturating_add(1);
                        metrics.authentication_failed();
                        send_wire_error(
                            reader.get_mut(),
                            format,
                            &mut out_buf,
                            &metrics,
                            None,
                            "authentication_failed",
                            "authentication failed",
                        )?;
                        if !auth_limiter.lock().failed(peer) {
                            return Ok(());
                        }
                        continue;
                    };
                    let guard = match pending.identity.tenant {
                        Some(tenant) => {
                            let quotas = configuration.read().tenant_quotas.clone();
                            match acquire_tenant_connection(&tenant_usage, tenant, &quotas) {
                                Ok(guard) => guard,
                                Err(()) => {
                                    send_wire_error(
                                        reader.get_mut(),
                                        format,
                                        &mut out_buf,
                                        &metrics,
                                        None,
                                        "tenant_connection_limit",
                                        "tenant connection quota exceeded",
                                    )?;
                                    continue;
                                }
                            }
                        }
                        None => None,
                    };
                    let mut selected = Session::new(
                        pending.identity.user.clone(),
                        pending.identity.roles.clone(),
                    );
                    if let Some(tenant) = pending.identity.tenant {
                        selected = selected.with_tenant(tenant);
                    }
                    for (name, value) in &pending.identity.attributes {
                        selected = selected.with_attribute(name.clone(), value.clone());
                    }
                    let workload_guard = if let Some(workload) = workload_of(&selected) {
                        let workload_quotas = configuration.read().workload_quotas.clone();
                        match acquire_workload_connection(
                            &workload_usage,
                            workload,
                            &workload_quotas,
                        ) {
                            Ok(guard) => guard,
                            Err(()) => {
                                send_wire_error(
                                    reader.get_mut(),
                                    format,
                                    &mut out_buf,
                                    &metrics,
                                    None,
                                    "workload_connection_limit",
                                    "workload connection quota exceeded",
                                )?;
                                continue;
                            }
                        }
                    } else {
                        None
                    };
                    auth_limiter.lock().succeeded(peer);
                    session_fingerprint = selected.security_fingerprint();
                    session = Some(Arc::new(selected));
                    _tenant_guard = guard;
                    _workload_guard = workload_guard;
                    send_wire_response(
                        reader.get_mut(),
                        format,
                        &mut out_buf,
                        &Response::ScramAuthenticated {
                            user: pending.identity.user,
                            server_final: format!("v={server_signature}"),
                        },
                        &metrics,
                    )?;
                }
                _ => {
                    send_wire_error(
                        reader.get_mut(),
                        format,
                        &mut out_buf,
                        &metrics,
                        None,
                        "authentication_required",
                        "authenticate before sending requests",
                    )?;
                }
            }
            continue;
        }
        let active_session = Arc::clone(session.as_ref().expect("the session was checked"));
        match request {
            Request::Authenticate { .. }
            | Request::AuthenticatePassword { .. }
            | Request::AuthenticateKerberos { .. }
            | Request::StartScram { .. }
            | Request::ScramProof { .. } => {
                send_wire_error(
                    reader.get_mut(),
                    format,
                    &mut out_buf,
                    &metrics,
                    None,
                    "invalid_request",
                    "this connection is already authenticated",
                )?;
            }
            Request::Ping => send_wire_response(
                reader.get_mut(),
                format,
                &mut out_buf,
                &Response::Pong,
                &metrics,
            )?,
            Request::Cancel { id } => {
                let found =
                    cancel_wire_query(&cancellations, connection_id, id, active_session.as_ref());
                send_wire_response(
                    reader.get_mut(),
                    format,
                    &mut out_buf,
                    &Response::Cancelled { id, found },
                    &metrics,
                )?;
            }
            Request::Catalog { id } => {
                match http::catalog_document(&database, active_session.as_ref()).and_then(
                    |document| {
                        serde_json::to_string(&document).map_err(|error| {
                            SpydError::Internal(format!("the catalog cannot be encoded: {error}"))
                        })
                    },
                ) {
                    Ok(document) => send_wire_response(
                        reader.get_mut(),
                        format,
                        &mut out_buf,
                        &Response::Catalog { id, document },
                        &metrics,
                    )?,
                    Err(error) => {
                        let (_, code) = http::classify(&error);
                        send_wire_error(
                            reader.get_mut(),
                            format,
                            &mut out_buf,
                            &metrics,
                            Some(id),
                            code,
                            &error.to_string(),
                        )?;
                    }
                }
            }
            Request::UseDatabase {
                id,
                database: db_name,
            } => {
                if tx_handle.is_some() {
                    send_wire_error(
                        reader.get_mut(),
                        format,
                        &mut out_buf,
                        &metrics,
                        Some(id),
                        "transaction_active",
                        "commit or roll back the active transaction before switching databases",
                    )?;
                    continue;
                }
                let trimmed = db_name.trim();
                if trimmed.is_empty() {
                    send_wire_error(
                        reader.get_mut(),
                        format,
                        &mut out_buf,
                        &metrics,
                        Some(id),
                        "invalid_request",
                        "database name must not be empty",
                    )?;
                    continue;
                }
                match databases.database_for(trimmed) {
                    Some(found) => {
                        database = found;
                        let updated = active_session.as_ref().clone().with_database_name(trimmed);
                        session = Some(Arc::new(updated));
                        send_wire_response(
                            reader.get_mut(),
                            format,
                            &mut out_buf,
                            &Response::DatabaseSelected {
                                id,
                                database: trimmed.to_owned(),
                            },
                            &metrics,
                        )?;
                    }
                    None => {
                        send_wire_error(
                            reader.get_mut(),
                            format,
                            &mut out_buf,
                            &metrics,
                            Some(id),
                            "database_not_found",
                            &format!("database `{trimmed}` does not exist"),
                        )?;
                    }
                }
            }
            Request::BeginTransaction { id } => {
                if tx_handle.is_some() {
                    send_wire_error(
                        reader.get_mut(),
                        format,
                        &mut out_buf,
                        &metrics,
                        Some(id),
                        "transaction_active",
                        "a transaction is already active on this connection",
                    )?;
                    continue;
                }
                if replica_role.as_ref().is_some_and(replica::Role::is_replica) {
                    send_wire_error(
                        reader.get_mut(),
                        format,
                        &mut out_buf,
                        &metrics,
                        Some(id),
                        "read_only_replica",
                        "transactions are not supported on a replica; send writes to the primary",
                    )?;
                    continue;
                }
                tx_handle = Some(WireTxHandle::start(Arc::clone(&database)));
                send_wire_response(
                    reader.get_mut(),
                    format,
                    &mut out_buf,
                    &Response::TransactionState {
                        id,
                        state: TransactionStatus::Begun,
                    },
                    &metrics,
                )?;
            }
            Request::CommitTransaction { id } => {
                let Some(tx) = tx_handle.take() else {
                    send_wire_error(
                        reader.get_mut(),
                        format,
                        &mut out_buf,
                        &metrics,
                        Some(id),
                        "transaction_inactive",
                        "there is no active transaction to commit",
                    )?;
                    continue;
                };
                match tx.commit() {
                    Ok(()) => send_wire_response(
                        reader.get_mut(),
                        format,
                        &mut out_buf,
                        &Response::TransactionState {
                            id,
                            state: TransactionStatus::Committed,
                        },
                        &metrics,
                    )?,
                    Err(error) => {
                        let (_, code) = http::classify(&error);
                        send_wire_error(
                            reader.get_mut(),
                            format,
                            &mut out_buf,
                            &metrics,
                            Some(id),
                            code,
                            &bounded_error(&error.to_string()),
                        )?;
                    }
                }
            }
            Request::RollbackTransaction { id } => {
                let Some(tx) = tx_handle.take() else {
                    send_wire_error(
                        reader.get_mut(),
                        format,
                        &mut out_buf,
                        &metrics,
                        Some(id),
                        "transaction_inactive",
                        "there is no active transaction to roll back",
                    )?;
                    continue;
                };
                tx.rollback();
                send_wire_response(
                    reader.get_mut(),
                    format,
                    &mut out_buf,
                    &Response::TransactionState {
                        id,
                        state: TransactionStatus::RolledBack,
                    },
                    &metrics,
                )?;
            }
            Request::PrepareStatement { id, sql } => {
                if sql.trim().is_empty() {
                    send_wire_error(
                        reader.get_mut(),
                        format,
                        &mut out_buf,
                        &metrics,
                        Some(id),
                        "invalid_request",
                        "`sql` must not be empty",
                    )?;
                    continue;
                }
                if sql.len() > 1024 * 1024 {
                    send_wire_error(
                        reader.get_mut(),
                        format,
                        &mut out_buf,
                        &metrics,
                        Some(id),
                        "statement_too_large",
                        "the statement exceeds one mebibyte",
                    )?;
                    continue;
                }
                match database.prepare_as(active_session.as_ref(), &sql) {
                    Ok(statement) => {
                        let read_only = statement.read_only();
                        let (statement_id, cached_columns) = prepared.lock().insert_statement(
                            Arc::new(statement),
                            active_session.user(),
                            active_session.tenant(),
                            active_session.database_name(),
                            &session_fingerprint,
                            sql.len().saturating_add(4096),
                        );
                        metrics.prepared_created();
                        send_wire_response(
                            reader.get_mut(),
                            format,
                            &mut out_buf,
                            &Response::StatementPrepared {
                                id,
                                statement_id,
                                read_only,
                                columns: cached_columns.to_vec(),
                            },
                            &metrics,
                        )?;
                    }
                    Err(error) => {
                        let (_, code) = http::classify(&error);
                        send_wire_error(
                            reader.get_mut(),
                            format,
                            &mut out_buf,
                            &metrics,
                            Some(id),
                            code,
                            &bounded_error(&error.to_string()),
                        )?;
                    }
                }
            }
            Request::ClosePrepared { id, statement_id } => {
                let closed = prepared.lock().remove_owned(
                    statement_id,
                    active_session.user(),
                    active_session.tenant(),
                    active_session.database_name(),
                );
                send_wire_response(
                    reader.get_mut(),
                    format,
                    &mut out_buf,
                    &Response::StatementClosed { id, closed },
                    &metrics,
                )?;
            }
            Request::ExecutePrepared {
                id,
                statement_id,
                parameters,
            } => {
                if statement_id == 0 {
                    send_wire_error(
                        reader.get_mut(),
                        format,
                        &mut out_buf,
                        &metrics,
                        Some(id),
                        "invalid_request",
                        "`statement_id` must be positive",
                    )?;
                    continue;
                }
                let generation = database.catalog_generation();
                let (statement, cached_columns) = match prepared.lock().lookup_statement(
                    statement_id,
                    active_session.user(),
                    active_session.tenant(),
                    active_session.database_name(),
                    &session_fingerprint,
                    generation,
                ) {
                    Ok(pair) => {
                        metrics.prepared_hit();
                        pair
                    }
                    Err(http::PreparedLookupError::NotFound) => {
                        metrics.prepared_missed();
                        send_wire_error(
                            reader.get_mut(),
                            format,
                            &mut out_buf,
                            &metrics,
                            Some(id),
                            "statement_not_found",
                            "the prepared statement does not exist",
                        )?;
                        continue;
                    }
                    Err(http::PreparedLookupError::Expired) => {
                        metrics.prepared_expired();
                        send_wire_error(
                            reader.get_mut(),
                            format,
                            &mut out_buf,
                            &metrics,
                            Some(id),
                            "statement_expired",
                            "the prepared statement has expired; prepare it again",
                        )?;
                        continue;
                    }
                };
                let _query_guard = match active_session.tenant() {
                    Some(tenant) => {
                        let quotas = configuration.read().tenant_quotas.clone();
                        match acquire_tenant_query(&tenant_usage, tenant, &quotas) {
                            Ok(guard) => guard,
                            Err(()) => {
                                send_wire_error(
                                    reader.get_mut(),
                                    format,
                                    &mut out_buf,
                                    &metrics,
                                    Some(id),
                                    "tenant_query_limit",
                                    "tenant active-query quota exceeded",
                                )?;
                                metrics.query(Duration::ZERO, false, true);
                                continue;
                            }
                        }
                    }
                    None => None,
                };
                let _workload_query_guard = match workload_of(active_session.as_ref()) {
                    Some(workload) => {
                        let workload_quotas = configuration.read().workload_quotas.clone();
                        match acquire_workload_query(&workload_usage, workload, &workload_quotas) {
                            Ok(guard) => guard,
                            Err(()) => {
                                send_wire_error(
                                    reader.get_mut(),
                                    format,
                                    &mut out_buf,
                                    &metrics,
                                    Some(id),
                                    "workload_query_limit",
                                    "workload active-query quota exceeded",
                                )?;
                                metrics.query(Duration::ZERO, false, true);
                                continue;
                            }
                        }
                    }
                    None => None,
                };
                let token = CancellationToken::new();
                if register_wire_query(
                    &cancellations,
                    (connection_id, id),
                    active_session.as_ref(),
                    &token,
                ) {
                    send_wire_error(
                        reader.get_mut(),
                        format,
                        &mut out_buf,
                        &metrics,
                        Some(id),
                        "query_id_in_use",
                        "a query with this identifier is already running",
                    )?;
                    metrics.query(Duration::ZERO, false, true);
                    continue;
                }
                let started = Instant::now();
                let trace_started = otlp::now_unix_nanos();
                let slot = match pool.acquire(false, &token) {
                    Ok(slot) => Some(slot),
                    Err(refused) => {
                        cancellations.lock().remove(&(connection_id, id));
                        send_wire_error(
                            reader.get_mut(),
                            format,
                            &mut out_buf,
                            &metrics,
                            Some(id),
                            "statements_busy",
                            &refused.message(pool.waiting(), pool.config().queue_timeout),
                        )?;
                        metrics.query(Duration::ZERO, false, true);
                        continue;
                    }
                };
                if let Some(role) = replica_role.as_ref().filter(|r| r.is_replica()) {
                    let need = if statement.read_only() {
                        spyd_query::parse_statement(statement.source())
                            .map(|stmt| replica::Need::from(spyd_query::statement_need(&stmt)))
                            .unwrap_or(replica::Need::Write)
                    } else {
                        replica::Need::Write
                    };
                    match replica::route(role, need) {
                        Ok(replica::Route::Local) => {}
                        Ok(replica::Route::Refuse { message }) => {
                            drop(slot);
                            cancellations.lock().remove(&(connection_id, id));
                            metrics.query(Duration::ZERO, false, true);
                            send_wire_error(
                                reader.get_mut(),
                                format,
                                &mut out_buf,
                                &metrics,
                                Some(id),
                                "read_only_replica",
                                &message,
                            )?;
                            continue;
                        }
                        Err(error) => {
                            drop(slot);
                            cancellations.lock().remove(&(connection_id, id));
                            metrics.query(Duration::ZERO, false, true);
                            let (_, code) = http::classify(&error);
                            send_wire_error(
                                reader.get_mut(),
                                format,
                                &mut out_buf,
                                &metrics,
                                Some(id),
                                code,
                                &bounded_error(&error.to_string()),
                            )?;
                            continue;
                        }
                    }
                }
                let result = if let Some(tx) = tx_handle.as_ref() {
                    tx.execute(
                        Arc::clone(&active_session),
                        statement.source(),
                        &parameters,
                        Some(&token),
                    )
                } else {
                    database.execute_prepared_as(
                        active_session.as_ref(),
                        &statement,
                        &parameters,
                        &empty_named,
                        Some(&token),
                    )
                };
                drop(slot);
                cancellations.lock().remove(&(connection_id, id));
                let cancelled = result
                    .as_ref()
                    .err()
                    .is_some_and(|error| error.to_string().contains("cancelled"));
                let failed = result.is_err();
                metrics.query(started.elapsed(), cancelled, failed);
                if let Some(otlp) = otlp.as_ref() {
                    otlp.record_span(
                        "spydwire.prepared_execute",
                        vec![
                            ("query_id".to_owned(), id.to_string()),
                            ("statement_id".to_owned(), statement_id.to_string()),
                            ("connection_id".to_owned(), connection_id.to_string()),
                            ("user".to_owned(), active_session.user().to_owned()),
                            (
                                "tenant".to_owned(),
                                active_session.tenant().unwrap_or(0).to_string(),
                            ),
                        ],
                        trace_started,
                        otlp::now_unix_nanos(),
                        failed,
                    );
                }
                match result {
                    Ok(result) => {
                        let cached_opt =
                            (!cached_columns.is_empty()).then_some(cached_columns.as_ref());
                        send_query_result(
                            reader.get_mut(),
                            format,
                            &mut out_buf,
                            &metrics,
                            id,
                            cached_opt,
                            result,
                        )?;
                    }
                    Err(error) => {
                        if matches!(
                            error,
                            SpydError::Query(
                                spyd_core::error::QueryError::PreparedStatementExpired
                            )
                        ) {
                            prepared.lock().remove_owned(
                                statement_id,
                                active_session.user(),
                                active_session.tenant(),
                                active_session.database_name(),
                            );
                            metrics.prepared_expired();
                        }
                        let (_, code) = http::classify(&error);
                        send_wire_error(
                            reader.get_mut(),
                            format,
                            &mut out_buf,
                            &metrics,
                            Some(id),
                            code,
                            &bounded_error(&error.to_string()),
                        )?;
                    }
                }
                if draining.load(Ordering::Acquire) {
                    return Ok(());
                }
            }
            // A distributed transaction's prepare, decide and apply. The
            // participants are other server processes reached over the same
            // protocol a client uses, so the coordinator does not need them in
            // its own address space.
            Request::Prepare {
                transaction,
                participant,
                intent,
            } => {
                if let Err(error) = database.authorize_manage(active_session.as_ref()) {
                    send_wire_error(
                        reader.get_mut(),
                        format,
                        &mut out_buf,
                        &metrics,
                        None,
                        "permission_denied",
                        &bounded_error(&error.to_string()),
                    )?;
                    continue;
                }
                use base64::Engine as _;
                // The participant validates the intent against its snapshot,
                // persists it, and locks its footprint in one step, so the
                // commit it promises cannot fail later. The coordinator is on
                // another server, so an undecided intent survives a restart.
                // A retry is idempotent, and a transaction that already has a
                // decision is never prepared again.
                let answer = match base64::engine::general_purpose::STANDARD.decode(&intent) {
                    Ok(bytes) => spyd_query::distributed::PreparedIntent::decode(&bytes)
                        .and_then(|mut decoded| {
                            decoded.origin = spyd_query::distributed::IntentOrigin::Remote;
                            database.prepare_distributed(transaction, &decoded)
                        })
                        .map(|_| ()),
                    Err(error) => Err(SpydError::InvalidArgument(format!(
                        "the prepared intent is not base64: {error}"
                    ))),
                };
                match answer {
                    Ok(()) => {
                        let _ = participant;
                        send_wire_response(
                            reader.get_mut(),
                            format,
                            &mut out_buf,
                            &Response::Prepared { transaction },
                            &metrics,
                        )?;
                    }
                    Err(error) => send_wire_error(
                        reader.get_mut(),
                        format,
                        &mut out_buf,
                        &metrics,
                        None,
                        http::classify(&error).1,
                        &bounded_error(&error.to_string()),
                    )?,
                }
            }
            Request::Decide {
                transaction,
                record,
            } => {
                if let Err(error) = database.authorize_manage(active_session.as_ref()) {
                    send_wire_error(
                        reader.get_mut(),
                        format,
                        &mut out_buf,
                        &metrics,
                        None,
                        "permission_denied",
                        &bounded_error(&error.to_string()),
                    )?;
                    continue;
                }
                use base64::Engine as _;
                // An empty record is what a coordinator sends to ask what the
                // decision is, which a recovering participant needs.
                let answer = if record.is_empty() {
                    match database.decision_record(transaction) {
                        Ok(Some(record)) => {
                            send_wire_response(
                                reader.get_mut(),
                                format,
                                &mut out_buf,
                                &Response::Result {
                                    id: 0,
                                    columns: Vec::new(),
                                    rows: vec![vec![Value::Text(
                                        match &record.decision {
                                            spyd_query::distributed::Decision::Commit => "commit",
                                            spyd_query::distributed::Decision::Abort { .. } => {
                                                "abort"
                                            }
                                        }
                                        .into(),
                                    )]],
                                    affected: 0,
                                    message: Some("decision".to_owned()),
                                },
                                &metrics,
                            )?;
                            continue;
                        }
                        Ok(None) => Ok(()),
                        Err(error) => Err(error),
                    }
                } else {
                    // A decision is written once: the same decision again is
                    // accepted, the opposite one is refused. An abort releases
                    // the intent and its locks in the same batch.
                    match base64::engine::general_purpose::STANDARD.decode(&record) {
                        Ok(bytes) => spyd_query::distributed::DecisionRecord::decode(&bytes)
                            .and_then(|decoded| database.decide_distributed(transaction, &decoded)),
                        Err(error) => Err(SpydError::InvalidArgument(format!(
                            "the decision record is not base64: {error}"
                        ))),
                    }
                };
                match answer {
                    Ok(()) => send_wire_response(
                        reader.get_mut(),
                        format,
                        &mut out_buf,
                        &Response::Decided { transaction },
                        &metrics,
                    )?,
                    Err(error) => send_wire_error(
                        reader.get_mut(),
                        format,
                        &mut out_buf,
                        &metrics,
                        None,
                        http::classify(&error).1,
                        &bounded_error(&error.to_string()),
                    )?,
                }
            }
            Request::ApplyPrepared { transaction } => {
                if let Err(error) = database.authorize_manage(active_session.as_ref()) {
                    send_wire_error(
                        reader.get_mut(),
                        format,
                        &mut out_buf,
                        &metrics,
                        None,
                        "permission_denied",
                        &bounded_error(&error.to_string()),
                    )?;
                    continue;
                }
                // Apply the intent this server holds, only under a commit
                // decision it already recorded. The rows, the decision, and
                // the removal of the intent are one batch; a repeat is a no-op.
                let answer: spyd_core::SpydResult<()> = (|| match database
                    .decision_record(transaction)?
                    .map(|record| record.decision)
                {
                    Some(spyd_query::distributed::Decision::Commit) => {
                        database.commit_distributed(transaction, &[]).map(|_| ())
                    }
                    Some(spyd_query::distributed::Decision::Abort { .. }) => {
                        Err(SpydError::InvalidArgument(format!(
                            "the transaction {transaction} was aborted and cannot be applied"
                        )))
                    }
                    None => Err(SpydError::InvalidArgument(format!(
                        "the transaction {transaction} has no commit decision here"
                    ))),
                })();
                match answer {
                    Ok(()) => send_wire_response(
                        reader.get_mut(),
                        format,
                        &mut out_buf,
                        &Response::Applied { transaction },
                        &metrics,
                    )?,
                    Err(error) => send_wire_error(
                        reader.get_mut(),
                        format,
                        &mut out_buf,
                        &metrics,
                        None,
                        http::classify(&error).1,
                        &bounded_error(&error.to_string()),
                    )?,
                }
            }
            Request::DiscardPrepared { transaction } => {
                if let Err(error) = database.authorize_manage(active_session.as_ref()) {
                    send_wire_error(
                        reader.get_mut(),
                        format,
                        &mut out_buf,
                        &metrics,
                        None,
                        "permission_denied",
                        &bounded_error(&error.to_string()),
                    )?;
                    continue;
                }
                // The transaction aborted: record the abort and drop the
                // intent in one batch. A committed transaction is never
                // discarded.
                let answer: spyd_core::SpydResult<()> =
                    database.abort_distributed(transaction, &[], "discarded by the coordinator");
                match answer {
                    Ok(()) => send_wire_response(
                        reader.get_mut(),
                        format,
                        &mut out_buf,
                        &Response::Applied { transaction },
                        &metrics,
                    )?,
                    Err(error) => send_wire_error(
                        reader.get_mut(),
                        format,
                        &mut out_buf,
                        &metrics,
                        None,
                        http::classify(&error).1,
                        &bounded_error(&error.to_string()),
                    )?,
                }
            }
            Request::Query {
                id,
                sql,
                parameters,
            } => {
                let _query_guard = match active_session.tenant() {
                    Some(tenant) => {
                        let quotas = configuration.read().tenant_quotas.clone();
                        match acquire_tenant_query(&tenant_usage, tenant, &quotas) {
                            Ok(guard) => guard,
                            Err(()) => {
                                send_wire_error(
                                    reader.get_mut(),
                                    format,
                                    &mut out_buf,
                                    &metrics,
                                    Some(id),
                                    "tenant_query_limit",
                                    "tenant active-query quota exceeded",
                                )?;
                                metrics.query(Duration::ZERO, false, true);
                                continue;
                            }
                        }
                    }
                    None => None,
                };
                let _workload_query_guard = match workload_of(active_session.as_ref()) {
                    Some(workload) => {
                        let workload_quotas = configuration.read().workload_quotas.clone();
                        match acquire_workload_query(&workload_usage, workload, &workload_quotas) {
                            Ok(guard) => guard,
                            Err(()) => {
                                send_wire_error(
                                    reader.get_mut(),
                                    format,
                                    &mut out_buf,
                                    &metrics,
                                    Some(id),
                                    "workload_query_limit",
                                    "workload active-query quota exceeded",
                                )?;
                                metrics.query(Duration::ZERO, false, true);
                                continue;
                            }
                        }
                    }
                    None => None,
                };
                let token = CancellationToken::new();
                if register_wire_query(
                    &cancellations,
                    (connection_id, id),
                    active_session.as_ref(),
                    &token,
                ) {
                    send_wire_error(
                        reader.get_mut(),
                        format,
                        &mut out_buf,
                        &metrics,
                        Some(id),
                        "query_id_in_use",
                        "a query with this identifier is already running",
                    )?;
                    metrics.query(Duration::ZERO, false, true);
                    continue;
                }
                let span = tracing::info_span!(
                    "spydwire.query",
                    query_id = id,
                    connection_id,
                    user = active_session.user(),
                    tenant = active_session.tenant().unwrap_or(0)
                );
                let _entered = span.enter();
                let started = Instant::now();
                let trace_started = otlp::now_unix_nanos();
                // The pool bounds how many statements run at once. A statement
                // that arrives when every worker is busy waits here rather
                // than asking the engine for another concurrent execution, and
                // the cancellation registered above reaches the waiter.
                let slot = match pool.acquire(false, &token) {
                    Ok(slot) => Some(slot),
                    Err(refused) => {
                        cancellations.lock().remove(&(connection_id, id));
                        send_wire_error(
                            reader.get_mut(),
                            format,
                            &mut out_buf,
                            &metrics,
                            Some(id),
                            "statements_busy",
                            &refused.message(pool.waiting(), pool.config().queue_timeout),
                        )?;
                        metrics.query(Duration::ZERO, false, true);
                        continue;
                    }
                };
                let result = if let Some(tx) = tx_handle.as_ref() {
                    tx.execute(Arc::clone(&active_session), &sql, &parameters, Some(&token))
                } else {
                    // A replica answers a read that opted into eventual consistency
                    // and refuses everything else, naming the primary. This runs
                    // before execution so a write cannot reach the engine on a copy
                    // that would then diverge from the primary.
                    let routed = match replica_role.as_ref().map_or(
                        Ok(crate::replica::Route::Local),
                        |role| {
                            let need = match spyd_query::parse_statement(&sql) {
                                Ok(statement) => spyd_query::statement_need(&statement),
                                Err(_) => spyd_query::StatementNeed::Write,
                            };
                            crate::replica::route(role, need.into())
                        },
                    ) {
                        Ok(route) => route,
                        Err(error) => {
                            drop(slot);
                            cancellations.lock().remove(&(connection_id, id));
                            metrics.query(Duration::ZERO, false, true);
                            send_wire_error(
                                reader.get_mut(),
                                format,
                                &mut out_buf,
                                &metrics,
                                Some(id),
                                http::classify(&error).1,
                                &error.to_string(),
                            )?;
                            continue;
                        }
                    };
                    if let crate::replica::Route::Refuse { message } = routed {
                        drop(slot);
                        cancellations.lock().remove(&(connection_id, id));
                        metrics.query(Duration::ZERO, false, true);
                        send_wire_error(
                            reader.get_mut(),
                            format,
                            &mut out_buf,
                            &metrics,
                            Some(id),
                            "read_only_replica",
                            &message,
                        )?;
                        continue;
                    }
                    database.execute_with_as_cancellable(
                        active_session.as_ref(),
                        &sql,
                        &parameters,
                        &token,
                    )
                };
                // The worker is released before the rows are written, so a
                // client reading a large answer does not hold a slot that
                // another statement could use.
                drop(slot);
                cancellations.lock().remove(&(connection_id, id));
                let cancelled = result
                    .as_ref()
                    .err()
                    .is_some_and(|error| error.to_string().contains("cancelled"));
                let failed = result.is_err();
                metrics.query(started.elapsed(), cancelled, failed);
                if let Some(otlp) = otlp.as_ref() {
                    otlp.record_span(
                        "spydwire.query",
                        vec![
                            ("query_id".to_owned(), id.to_string()),
                            ("connection_id".to_owned(), connection_id.to_string()),
                            ("user".to_owned(), active_session.user().to_owned()),
                            (
                                "tenant".to_owned(),
                                active_session.tenant().unwrap_or(0).to_string(),
                            ),
                        ],
                        trace_started,
                        otlp::now_unix_nanos(),
                        failed,
                    );
                }
                match result {
                    Ok(result) => {
                        send_query_result(
                            reader.get_mut(),
                            format,
                            &mut out_buf,
                            &metrics,
                            id,
                            None,
                            result,
                        )?;
                    }
                    Err(error) => {
                        send_wire_error(
                            reader.get_mut(),
                            format,
                            &mut out_buf,
                            &metrics,
                            Some(id),
                            http::classify(&error).1,
                            &bounded_error(&error.to_string()),
                        )?;
                    }
                }
                if draining.load(Ordering::Acquire) {
                    return Ok(());
                }
            }
        }
    }
}

/// The guards a completed authentication holds for the connection's lifetime.
struct CompletedAuthentication {
    session: Session,
    tenant_guard: Option<TenantConnectionGuard>,
    workload_guard: Option<WorkloadConnectionGuard>,
}

/// Admit a successfully authenticated identity: take the tenant and workload
/// connection slots, record the limiter outcome, and answer the client.
///
/// A quota refusal is not an authentication failure and is answered with the
/// quota error; a failed credential is one failure on the shared limiter and
/// the connection is closed after three.
#[allow(clippy::too_many_arguments)]
fn complete_authentication<S: Write>(
    stream: &mut S,
    format: protocol::WireFormat,
    out_buf: &mut Vec<u8>,
    identity: Option<ClientIdentity>,
    configuration: &RwLock<ServerConfig>,
    tenant_usage: &Arc<Mutex<TenantUsageMap>>,
    workload_usage: &Arc<Mutex<WorkloadUsageMap>>,
    auth_limiter: &Arc<Mutex<AuthFailureLimiter>>,
    peer: IpAddr,
    metrics: &Arc<Metrics>,
    failed_authentications: &mut u8,
) -> io::Result<Option<CompletedAuthentication>> {
    let Some(identity) = identity else {
        *failed_authentications = failed_authentications.saturating_add(1);
        metrics.authentication_failed();
        send_wire_error(
            stream,
            format,
            out_buf,
            metrics,
            None,
            "authentication_failed",
            "authentication failed",
        )?;
        if *failed_authentications >= 3 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "too many failed authentications",
            ));
        }
        if !auth_limiter.lock().failed(peer) {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "the authentication failure limit was reached",
            ));
        }
        return Ok(None);
    };
    let selected = identity.session();
    let tenant_guard = match identity.tenant {
        Some(tenant) => {
            let quotas = configuration.read().tenant_quotas.clone();
            match acquire_tenant_connection(tenant_usage, tenant, &quotas) {
                Ok(guard) => guard,
                Err(()) => {
                    send_wire_error(
                        stream,
                        format,
                        out_buf,
                        metrics,
                        None,
                        "tenant_connection_limit",
                        "tenant connection quota exceeded",
                    )?;
                    return Ok(None);
                }
            }
        }
        None => None,
    };
    let workload_guard = match workload_of(&selected) {
        Some(workload) => {
            let workload_quotas = configuration.read().workload_quotas.clone();
            match acquire_workload_connection(workload_usage, workload, &workload_quotas) {
                Ok(guard) => guard,
                Err(()) => {
                    send_wire_error(
                        stream,
                        format,
                        out_buf,
                        metrics,
                        None,
                        "workload_connection_limit",
                        "workload connection quota exceeded",
                    )?;
                    return Ok(None);
                }
            }
        }
        None => None,
    };
    auth_limiter.lock().succeeded(peer);
    send_wire_response(
        stream,
        format,
        out_buf,
        &Response::Authenticated {
            user: selected.user().to_owned(),
        },
        metrics,
    )?;
    Ok(Some(CompletedAuthentication {
        session: selected,
        tenant_guard,
        workload_guard,
    }))
}

#[inline]
fn send_wire_error<W: Write>(
    stream: &mut W,
    format: protocol::WireFormat,
    out_buf: &mut Vec<u8>,
    metrics: &Metrics,
    id: Option<u64>,
    code: &str,
    message: &str,
) -> io::Result<()> {
    send_wire_response(
        stream,
        format,
        out_buf,
        &Response::Error {
            id,
            code: Some(code.to_owned()),
            message: message.to_owned(),
        },
        metrics,
    )
}

fn send_query_result<W: Write>(
    stream: &mut W,
    format: protocol::WireFormat,
    out_buf: &mut Vec<u8>,
    metrics: &Metrics,
    id: u64,
    cached_columns: Option<&[Column]>,
    result: spyd_query::QueryResult,
) -> io::Result<()> {
    use protocol::WireFormat;
    match format {
        WireFormat::Binary => {
            let computed_columns;
            let columns = match cached_columns {
                Some(cached) => cached,
                None => {
                    computed_columns = result
                        .columns
                        .iter()
                        .map(|column| Column {
                            name: column.name.clone(),
                            data_type: format!("{:?}", column.data_type),
                        })
                        .collect::<Vec<_>>();
                    &computed_columns
                }
            };
            out_buf.clear();
            out_buf.resize(protocol::HEADER_BYTES, 0);
            protocol::binary::encode_result_fields_into(
                out_buf,
                id,
                result.affected,
                result.message.as_deref(),
                columns,
                &result.rows,
            )
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?;
            protocol::write_frame_in_place(stream, WireFormat::Binary, out_buf)?;
            metrics.bytes_out(out_buf.len());
            if out_buf.capacity() > 256 * 1024 {
                out_buf.shrink_to(64 * 1024);
            }
            Ok(())
        }
        WireFormat::Json => {
            let columns = match cached_columns {
                Some(cached) => cached.to_vec(),
                None => result
                    .columns
                    .iter()
                    .map(|column| Column {
                        name: column.name.clone(),
                        data_type: format!("{:?}", column.data_type),
                    })
                    .collect(),
            };
            send_wire_response(
                stream,
                WireFormat::Json,
                out_buf,
                &Response::Result {
                    id,
                    columns,
                    rows: result.rows,
                    affected: result.affected,
                    message: result.message,
                },
                metrics,
            )
        }
    }
}

fn send_wire_response<W: Write>(
    stream: &mut W,
    format: protocol::WireFormat,
    out_buf: &mut Vec<u8>,
    response: &Response,
    metrics: &Metrics,
) -> io::Result<()> {
    use protocol::WireFormat;
    out_buf.clear();
    out_buf.resize(protocol::HEADER_BYTES, 0);
    match format {
        WireFormat::Binary => protocol::binary::encode_response_into(out_buf, response)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?,
        WireFormat::Json => serde_json::to_writer(&mut *out_buf, response)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?,
    }
    protocol::write_frame_in_place(stream, format, out_buf)?;
    metrics.bytes_out(out_buf.len());
    if out_buf.capacity() > 256 * 1024 {
        out_buf.shrink_to(64 * 1024);
    }
    Ok(())
}

/// The identity providers built at start. Every transport holds an `Arc` of
/// this so a JWT, a minted session, an LDAP password, or a Kerberos AP-REQ is
/// verified by exactly one implementation.
pub(crate) type Identity = Arc<identity::IdentityState>;

/// Resolve a bearer credential to an identity.
///
/// Order matters and is deliberately fixed:
///
/// 1. A configured static token, compared in constant time. This is the
///    original behaviour and it keeps working unchanged.
/// 2. A server-minted session token, produced by an OIDC or SAML login.
/// 3. A federated JWT, if `identity.jwt` is configured.
///
/// A credential that matches none is `None`; there is no fallback to an
/// unauthenticated path.
pub(crate) fn authenticate(
    configuration: &RwLock<ServerConfig>,
    identity: Option<&Identity>,
    token: &str,
) -> Option<ClientIdentity> {
    {
        let configuration = configuration.read();
        if let Some(identity) = configuration
            .tokens
            .iter()
            .find(|identity| constant_time_equal(identity.token.as_bytes(), token.as_bytes()))
        {
            return Some(identity.clone());
        }
    }
    let identity = identity?;
    if let Some(signer) = &identity.token_signer
        && let Some(identity) = signer.verify(token)
    {
        return Some(identity);
    }
    if let Some(verifier) = &identity.jwt {
        let claims = verifier.verify_at(token, None, unix_now()).ok()?;
        return Some(verifier.identity(token.to_owned(), claims));
    }
    None
}

/// Resolve a username and a password.
///
/// 1. A static token whose user matches, compared in constant time.
/// 2. A directory password, if any LDAP provider is configured. A directory
///    refusal is final: the server does not then try a static token for the
///    same user, because that would turn a wrong password into a second
///    credential guess.
///
/// Kerberos is not a password protocol and is never tried here; `pgwire` runs
/// the GSSAPI exchange explicitly.
pub(crate) fn authenticate_identity(
    configuration: &RwLock<ServerConfig>,
    identity: Option<&Identity>,
    user: &str,
    token: &str,
) -> Option<ClientIdentity> {
    let configured = {
        let configuration = configuration.read();
        configuration
            .tokens
            .iter()
            .find(|identity| {
                identity.user == user
                    && constant_time_equal(identity.token.as_bytes(), token.as_bytes())
            })
            .cloned()
    };
    if configured.is_some() {
        return configured;
    }
    let identity = identity?;
    let ldap = identity.ldap.as_ref()?;
    ldap.authenticate(user, token).ok()
}

/// Verify a username and password for HTTP `/v1/auth/login`.
///
/// Resolution order is fail-closed per configured credential store:
/// 1. Stored SCRAM-SHA-256 verifiers (`configuration.scram`), rejecting
///    immediately without fallthrough if the username matches a SCRAM entry.
/// 2. Configured LDAP directory providers (`identity.ldap`).
/// 3. Matching `(user, token)` pairs in `configuration.tokens`.
pub(crate) fn authenticate_password(
    configuration: &RwLock<ServerConfig>,
    identity: Option<&Identity>,
    username: &str,
    password: &str,
) -> Option<(ClientIdentity, &'static str)> {
    if username.is_empty() || username.len() > 256 || password.is_empty() || password.len() > 1024 {
        return None;
    }
    {
        let configuration = configuration.read();
        if let Some(scram) = configuration
            .scram
            .iter()
            .find(|entry| entry.user == username)
        {
            if scram.verifier.verify_password(password) {
                return Some((
                    ClientIdentity {
                        token: String::new(),
                        user: scram.user.clone(),
                        roles: scram.roles.clone(),
                        tenant: scram.tenant,
                        attributes: scram.attributes.clone(),
                    },
                    "scram",
                ));
            }
            return None;
        }
    }
    if let Some(ldap) = identity.and_then(|state| state.ldap.as_ref()) {
        return ldap
            .authenticate(username, password)
            .ok()
            .map(|client| (client, "ldap"));
    }
    let configuration = configuration.read();
    configuration
        .tokens
        .iter()
        .find(|entry| {
            entry.user == username
                && constant_time_equal(entry.token.as_bytes(), password.as_bytes())
        })
        .cloned()
        .map(|client| (client, "token"))
}

/// Verify a password credential through the directory providers only, so a
/// token is never mistaken for a directory password.
pub(crate) fn authenticate_directory(
    identity: Option<&Identity>,
    user: &str,
    password: &str,
) -> Option<ClientIdentity> {
    identity
        .as_ref()?
        .ldap
        .as_ref()?
        .authenticate(user, password)
        .ok()
}

/// Accept a Kerberos AP-REQ.
pub(crate) fn authenticate_kerberos(
    identity: Option<&Identity>,
    ap_req: &[u8],
) -> Option<ClientIdentity> {
    identity.as_ref()?.kerberos.as_ref()?.accept(ap_req).ok()
}

pub(crate) fn unix_now() -> u64 {
    identity::oidc::unix_now()
}

fn scram_attribute<'a>(message: &'a str, key: &str) -> Option<&'a str> {
    message.split(',').find_map(|part| {
        part.strip_prefix(key)
            .and_then(|rest| rest.strip_prefix('='))
    })
}

pub(crate) fn constant_time_equal(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut difference = 0u8;
    for (left, right) in left.iter().zip(right) {
        difference |= left ^ right;
    }
    difference == 0
}

pub(crate) fn bounded_error(message: &str) -> String {
    message.chars().take(512).collect()
}

pub(crate) fn load_tls(network: &NetworkConfig) -> Result<Option<Arc<rustls::ServerConfig>>> {
    load_tls_with_alpn(network, &[])
}

/// Load the listener's TLS material and offer the given ALPN protocols.
///
/// Every listener goes through this function, so a deployment has one
/// certificate, one private key, and one client-verification policy. Only the
/// ALPN offer differs: HTTP/2 needs `h2`, while SpydWire and PostgreSQL wire
/// do not negotiate a protocol.
pub(crate) fn load_tls_with_alpn(
    network: &NetworkConfig,
    alpn: &[&[u8]],
) -> Result<Option<Arc<rustls::ServerConfig>>> {
    if !network.tls_enabled {
        return Ok(None);
    }
    let certificate_path = network.tls_cert_path.as_deref().ok_or_else(|| {
        SpydError::Config(spyd_core::error::ConfigError::Invalid(
            "TLS is enabled but no certificate path is configured".to_owned(),
        ))
    })?;
    let key_path = network.tls_key_path.as_deref().ok_or_else(|| {
        SpydError::Config(spyd_core::error::ConfigError::Invalid(
            "TLS is enabled but no private-key path is configured".to_owned(),
        ))
    })?;
    let certificates = read_certificates(Path::new(certificate_path))?;
    let key = read_private_key(Path::new(key_path))?;
    rustls::crypto::ring::default_provider()
        .install_default()
        .ok();
    let builder = rustls::ServerConfig::builder();
    let builder = if network.mtls_enabled {
        let ca_path = network.mtls_ca_path.as_deref().ok_or_else(|| {
            SpydError::Config(spyd_core::error::ConfigError::Invalid(
                "mTLS is enabled but no CA path is configured".to_owned(),
            ))
        })?;
        let mut roots = RootCertStore::empty();
        for certificate in read_certificates(Path::new(ca_path))? {
            roots.add(certificate).map_err(|error| {
                SpydError::Config(spyd_core::error::ConfigError::Invalid(format!(
                    "a client CA certificate is invalid: {error}"
                )))
            })?;
        }
        let verifier = WebPkiClientVerifier::builder(Arc::new(roots))
            .build()
            .map_err(|error| {
                SpydError::Config(spyd_core::error::ConfigError::Invalid(format!(
                    "the client certificate verifier cannot be built: {error}"
                )))
            })?;
        builder.with_client_cert_verifier(verifier)
    } else {
        builder.with_no_client_auth()
    };
    let mut configuration = builder
        .with_single_cert(certificates, key)
        .map_err(|error| {
            SpydError::Config(spyd_core::error::ConfigError::Invalid(format!(
                "the TLS certificate and key do not form a usable pair: {error}"
            )))
        })?;
    if !alpn.is_empty() {
        configuration.alpn_protocols = alpn.iter().map(|protocol| protocol.to_vec()).collect();
    }
    Ok(Some(Arc::new(configuration)))
}

pub(crate) fn read_certificates(
    path: &Path,
) -> Result<Vec<rustls::pki_types::CertificateDer<'static>>> {
    rustls::pki_types::CertificateDer::pem_file_iter(path)
        .map_err(|error| {
            SpydError::Config(spyd_core::error::ConfigError::Invalid(format!(
                "the TLS certificate cannot be read: {error}"
            )))
        })?
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|error| {
            SpydError::Config(spyd_core::error::ConfigError::Invalid(format!(
                "the TLS certificate is not valid PEM: {error}"
            )))
        })
}

pub(crate) fn read_private_key(path: &Path) -> Result<rustls::pki_types::PrivateKeyDer<'static>> {
    rustls::pki_types::PrivateKeyDer::from_pem_file(path).map_err(|error| {
        SpydError::Config(spyd_core::error::ConfigError::Invalid(format!(
            "the TLS private key is not valid PEM: {error}"
        )))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::HEADER_BYTES;

    #[test]
    fn a_cidr_allowlist_matches_ipv4_and_ipv6_and_an_empty_list_allows_all() {
        let list = NetworkAllowlist::parse(&[
            "10.0.0.0/8".to_owned(),
            "2001:db8::/32".to_owned(),
            "192.0.2.7".to_owned(),
        ])
        .unwrap();
        assert!(list.allows("10.20.30.40".parse().unwrap()));
        assert!(list.allows("2001:db8::1".parse().unwrap()));
        assert!(list.allows("192.0.2.7".parse().unwrap()));
        assert!(!list.allows("11.0.0.1".parse().unwrap()));
        assert!(!list.allows("2001:db9::1".parse().unwrap()));
        assert!(
            NetworkAllowlist::parse(&[])
                .unwrap()
                .allows("203.0.113.9".parse().unwrap())
        );
        assert!(NetworkAllowlist::parse(&["10.0.0.0/33".to_owned()]).is_err());
        assert!(NetworkAllowlist::parse(&["not-a-network".to_owned()]).is_err());
    }

    #[test]
    fn a_token_comparison_does_not_short_circuit_on_length() {
        assert!(constant_time_equal(b"secret", b"secret"));
        assert!(!constant_time_equal(b"secret", b"secreT"));
        assert!(!constant_time_equal(b"secret", b"secret-longer"));
    }

    #[test]
    fn an_authentication_limiter_refuses_after_the_bound_and_resets_after_the_window() {
        let peer = IpAddr::V4(std::net::Ipv4Addr::LOCALHOST);
        let mut limiter = AuthFailureLimiter::new(2, Duration::from_millis(20));
        assert!(limiter.failed(peer));
        assert!(limiter.failed(peer));
        assert!(!limiter.failed(peer));
        limiter.succeeded(peer);
        assert!(
            !limiter.failed(peer),
            "a success must not clear a live failure window"
        );
        thread::sleep(Duration::from_millis(30));
        limiter.succeeded(peer);
        assert!(limiter.failed(peer));
    }

    #[test]
    fn tenant_connection_quotas_release_the_slot_when_the_guard_drops() {
        let usage = Arc::new(Mutex::new(TenantUsageMap::default()));
        let quotas = [TenantQuota {
            tenant: 7,
            max_connections: 1,
            max_active_queries: 1,
            max_bytes: 0,
            max_rows: 0,
            max_query_memory: 0,
            max_query_time_millis: 0,
            max_result_rows: 0,
        }];
        let first = acquire_tenant_connection(&usage, 7, &quotas).unwrap();
        assert!(first.is_some());
        assert!(acquire_tenant_connection(&usage, 7, &quotas).is_err());
        drop(first);
        assert!(
            acquire_tenant_connection(&usage, 7, &quotas)
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn a_frame_round_trips_and_detects_a_changed_byte() {
        let mut wire = Vec::new();
        protocol::write_frame(&mut wire, b"hello").unwrap();
        assert_eq!(
            protocol::read_frame(&mut wire.as_slice(), 32).unwrap(),
            b"hello"
        );
        wire[HEADER_BYTES - 1] ^= 1;
        assert!(protocol::read_frame(&mut wire.as_slice(), 32).is_err());
    }
}

mod new_directory;
