//! SonicWire server, authentication, TLS, cancellation, and lifecycle.
//!
//! The server owns one [`Database`] and serves framed SonicWire requests over
//! TCP. Every connection starts unauthenticated: the first successful
//! `Authenticate` message selects a [`Session`] from the configured
//! [`ClientIdentity`], and every subsequent query is executed with
//! `Database::execute_as_cancellable` so authorisation and row policies are
//! enforced by the engine rather than by the transport.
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
//! is refused by [`SonicConfig::validate`] unless TLS is enabled, so a
//! deployment cannot silently downgrade transport security.

pub mod protocol;
pub mod scram;

mod config;
mod metrics;
mod ops;

pub use config::{ServerFileConfig, TlsFiles};
pub use metrics::MetricsSnapshot;
pub use scram::{ScramIdentity, ScramVerifier};

struct PendingScram {
    identity: ScramIdentity,
    client_first: String,
    server_first: String,
    combined_nonce: String,
}

use std::collections::{BTreeMap, HashMap};
use std::io::{self, Read, Write};
use std::net::{IpAddr, SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use parking_lot::{Mutex, RwLock};
use rustls::RootCertStore;
use rustls::ServerConnection;
use rustls::pki_types::pem::PemObject;
use rustls::server::WebPkiClientVerifier;
use serde::{Deserialize, Serialize};
use sonic_core::config::{NetworkConfig, SonicConfig};
use sonic_core::types::datum::Value;
use sonic_core::{SonicError, SonicResult as Result};
use sonic_query::security::Session;
use sonic_query::{CancellationToken, Database};

use crate::metrics::Metrics;

pub use protocol::{
    Column, DEFAULT_MAX_FRAME_BYTES, Request, Response, decode_request, decode_response,
    encode_request, encode_response,
};

type Cancellations = Arc<Mutex<HashMap<(u64, u64), CancellationToken>>>;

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

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct TenantUsage {
    connections: usize,
    queries: usize,
}

#[derive(Default)]
struct TenantUsageMap {
    tenants: HashMap<u64, TenantUsage>,
}

struct TenantConnectionGuard {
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

struct TenantQueryGuard {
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

struct AuthFailureLimiter {
    failures: HashMap<IpAddr, (usize, Instant)>,
    limit: usize,
    window: Duration,
}

impl AuthFailureLimiter {
    fn new(limit: usize, window: Duration) -> AuthFailureLimiter {
        AuthFailureLimiter {
            failures: HashMap::new(),
            limit,
            window,
        }
    }

    fn succeeded(&mut self, peer: IpAddr) {
        self.failures.remove(&peer);
    }

    fn failed(&mut self, peer: IpAddr) -> bool {
        let now = Instant::now();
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

fn acquire_tenant_query(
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
    fn session(&self) -> Session {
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
    /// Idle read timeout. An idle connection is closed during a drain.
    #[serde(default = "default_idle_timeout")]
    pub idle_timeout: Duration,
    /// Optional loopback address for `/healthz`, `/readyz`, and `/metrics`.
    #[serde(default)]
    pub metrics_bind: Option<String>,
    /// Per-tenant connection and active-query limits.
    #[serde(default)]
    pub tenant_quotas: Vec<TenantQuota>,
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
}

fn default_max_frame() -> usize {
    DEFAULT_MAX_FRAME_BYTES
}

fn default_idle_timeout() -> Duration {
    Duration::from_secs(30)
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
            bind_address: "127.0.0.1".to_owned(),
            port: 0,
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            idle_timeout: default_idle_timeout(),
            metrics_bind: None,
            tenant_quotas: Vec::new(),
            auth_failure_limit: default_auth_failure_limit(),
            auth_failure_window: default_auth_failure_window(),
            tokens: Vec::new(),
            scram: Vec::new(),
        }
    }
}

/// The listening server. Keeping the handle is what keeps the listener alive.
pub struct ServerHandle {
    address: SocketAddr,
    configuration: Arc<RwLock<ServerConfig>>,
    draining: Arc<AtomicBool>,
    active: Arc<AtomicUsize>,
    cancellations: Cancellations,
    accept: Mutex<Option<JoinHandle<()>>>,
    metrics: Arc<Metrics>,
    metrics_address: Option<SocketAddr>,
    metrics_running: Arc<AtomicBool>,
    metrics_accept: Mutex<Option<JoinHandle<()>>>,
}

/// Bind and start a SonicWire server.
pub struct Server;

impl Server {
    /// Start the server for `database`.
    ///
    /// `engine` supplies TLS material and the production security policy;
    /// `configuration` supplies the listener and credentials.
    pub fn start(
        database: Arc<Database>,
        engine: SonicConfig,
        configuration: ServerConfig,
    ) -> Result<ServerHandle> {
        if configuration.tokens.is_empty() && configuration.scram.is_empty() {
            return Err(SonicError::InvalidArgument(
                "the server has no client credentials".to_owned(),
            ));
        }
        let address = format!("{}:{}", configuration.bind_address, configuration.port)
            .to_socket_addrs()
            .map_err(|error| {
                SonicError::InvalidArgument(format!("the bind address is invalid: {error}"))
            })?
            .next()
            .ok_or_else(|| {
                SonicError::InvalidArgument("the bind address resolves to nothing".to_owned())
            })?;
        if !engine.network.tls_enabled && !address.ip().is_loopback() {
            return Err(SonicError::InvalidArgument(
                "plaintext SonicWire is only allowed on a loopback address".to_owned(),
            ));
        }
        let tls = load_tls(&engine.network)?;
        let listener = TcpListener::bind(address).map_err(|error| {
            SonicError::InvalidArgument(format!("the server cannot bind: {error}"))
        })?;
        listener.set_nonblocking(true).map_err(SonicError::Io)?;
        let address = listener.local_addr().map_err(SonicError::Io)?;
        let metrics_bind = configuration.metrics_bind.clone();
        let configuration = Arc::new(RwLock::new(configuration));
        let draining = Arc::new(AtomicBool::new(false));
        let active = Arc::new(AtomicUsize::new(0));
        let cancellations = Arc::new(Mutex::new(HashMap::new()));
        let metrics = Arc::new(Metrics::default());
        let metrics_running = Arc::new(AtomicBool::new(true));
        let (metrics_address, metrics_accept) = match metrics_bind {
            Some(metrics_bind) => {
                let (address, thread) = ops::start(
                    &metrics_bind,
                    Arc::clone(&metrics),
                    Arc::clone(&draining),
                    Arc::clone(&metrics_running),
                )?;
                (Some(address), Some(thread))
            }
            None => (None, None),
        };
        let tenant_usage = Arc::new(Mutex::new(TenantUsageMap::default()));
        let auth_limiter = {
            let configuration = configuration.read();
            Arc::new(Mutex::new(AuthFailureLimiter::new(
                configuration.auth_failure_limit,
                configuration.auth_failure_window,
            )))
        };
        let maximum_connections = engine.network.max_connections;
        let accept = {
            let configuration = Arc::clone(&configuration);
            let draining = Arc::clone(&draining);
            let active = Arc::clone(&active);
            let cancellations = Arc::clone(&cancellations);
            let metrics = Arc::clone(&metrics);
            let tenant_usage = Arc::clone(&tenant_usage);
            let auth_limiter = Arc::clone(&auth_limiter);
            let tls = tls.clone();
            thread::Builder::new()
                .name("sonicwire-accept".to_owned())
                .spawn(move || {
                    accept_loop(
                        listener,
                        database,
                        configuration,
                        draining,
                        active,
                        cancellations,
                        metrics,
                        tenant_usage,
                        auth_limiter,
                        tls,
                        maximum_connections,
                    )
                })
                .map_err(|error| {
                    SonicError::Internal(format!("the acceptor cannot start: {error}"))
                })?
        };
        Ok(ServerHandle {
            address,
            configuration,
            draining,
            active,
            cancellations,
            accept: Mutex::new(Some(accept)),
            metrics,
            metrics_address,
            metrics_running,
            metrics_accept: Mutex::new(metrics_accept),
        })
    }
}

impl ServerHandle {
    /// The address the server is listening on.
    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// The address of the health and metrics endpoint, if configured.
    pub fn metrics_address(&self) -> Option<SocketAddr> {
        self.metrics_address
    }

    /// A point-in-time view of the server counters.
    pub fn metrics(&self) -> MetricsSnapshot {
        self.metrics.snapshot()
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
            return Err(SonicError::InvalidArgument(
                "a reload cannot remove every client credential".to_owned(),
            ));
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
        for ((_, query), token) in registry.iter() {
            if *query == id {
                token.cancel();
                found = true;
            }
        }
        found
    }

    /// Number of connections currently doing work.
    pub fn active_requests(&self) -> usize {
        self.active.load(Ordering::Acquire)
    }

    /// Stop accepting new SonicWire connections while leaving the metrics
    /// endpoint available. Readiness immediately reports 503.
    pub fn drain(&self) {
        self.draining.store(true, Ordering::Release);
        if let Some(accept) = self.accept.lock().take() {
            let _ = accept.join();
        }
    }

    /// Stop accepting, let in-flight statements finish, close idle
    /// connections, and stop the metrics endpoint. This method is idempotent.
    pub fn shutdown(&self) {
        self.drain();
        self.metrics_running.store(false, Ordering::Release);
        if let Some(metrics) = self.metrics_accept.lock().take() {
            let _ = metrics.join();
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
    database: Arc<Database>,
    configuration: Arc<RwLock<ServerConfig>>,
    draining: Arc<AtomicBool>,
    active: Arc<AtomicUsize>,
    cancellations: Cancellations,
    metrics: Arc<Metrics>,
    tenant_usage: Arc<Mutex<TenantUsageMap>>,
    auth_limiter: Arc<Mutex<AuthFailureLimiter>>,
    tls: Option<Arc<rustls::ServerConfig>>,
    maximum_connections: usize,
) {
    let mut connection_id = 0u64;
    while !draining.load(Ordering::Acquire) {
        match listener.accept() {
            Ok((stream, peer)) => {
                if active.load(Ordering::Acquire) >= maximum_connections {
                    drop(stream);
                    continue;
                }
                let database = Arc::clone(&database);
                let configuration = Arc::clone(&configuration);
                let draining = Arc::clone(&draining);
                let active = Arc::clone(&active);
                let cancellations = Arc::clone(&cancellations);
                let metrics = Arc::clone(&metrics);
                let tenant_usage = Arc::clone(&tenant_usage);
                let auth_limiter = Arc::clone(&auth_limiter);
                let tls = tls.clone();
                let idle_timeout = configuration.read().idle_timeout;
                connection_id = connection_id.wrapping_add(1);
                let connection_id = connection_id;
                let _ = thread::Builder::new()
                    .name("sonicwire-connection".to_owned())
                    .spawn(move || {
                        let _guard = ActiveGuard::new(&active, &metrics);
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_read_timeout(Some(idle_timeout));
                        let _ = stream.set_write_timeout(Some(idle_timeout));
                        serve_connection(
                            stream,
                            tls,
                            ConnectionContext {
                                database,
                                configuration,
                                draining,
                                cancellations,
                                metrics,
                                tenant_usage,
                                auth_limiter,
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

struct ActiveGuard {
    active: Arc<AtomicUsize>,
    metrics: Arc<Metrics>,
}

impl ActiveGuard {
    fn new(active: &Arc<AtomicUsize>, metrics: &Arc<Metrics>) -> ActiveGuard {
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
    database: Arc<Database>,
    configuration: Arc<RwLock<ServerConfig>>,
    draining: Arc<AtomicBool>,
    cancellations: Cancellations,
    metrics: Arc<Metrics>,
    tenant_usage: Arc<Mutex<TenantUsageMap>>,
    auth_limiter: Arc<Mutex<AuthFailureLimiter>>,
    peer: IpAddr,
    connection_id: u64,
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
            let mut stream = rustls::StreamOwned::new(connection, stream);
            let _ = serve_stream(&mut stream, context);
        }
        None => {
            let mut stream = stream;
            let _ = serve_stream(&mut stream, context);
        }
    }
}

fn serve_stream<S: Read + Write>(stream: &mut S, context: ConnectionContext) -> io::Result<()> {
    let ConnectionContext {
        database,
        configuration,
        draining,
        cancellations,
        metrics,
        tenant_usage,
        auth_limiter,
        peer,
        connection_id,
    } = context;
    let maximum = configuration.read().max_frame_bytes;
    let write_response =
        |stream: &mut S, response: &Response| send_response(stream, response, &metrics);
    let mut session: Option<Session> = None;
    let mut _tenant_guard: Option<TenantConnectionGuard> = None;
    let mut pending_scram: Option<PendingScram> = None;
    let mut failed_authentications = 0u8;
    loop {
        if draining.load(Ordering::Acquire) {
            return Ok(());
        }
        let body = match protocol::read_frame(stream, maximum) {
            Ok(body) => {
                metrics.bytes_in(body.len().saturating_add(protocol::HEADER_BYTES));
                body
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
        let request = match decode_request(&body) {
            Ok(request) => request,
            Err(_) => {
                write_response(
                    stream,
                    &Response::Error {
                        id: None,
                        message: "the request is not valid SonicWire JSON".to_owned(),
                    },
                )?;
                continue;
            }
        };
        if session.is_none() {
            match request {
                Request::Authenticate { token } => {
                    if let Some(identity) = authenticate(&configuration, &token) {
                        let selected = identity.session();
                        let quotas = configuration.read().tenant_quotas.clone();
                        let guard = match identity.tenant {
                            Some(tenant) => {
                                match acquire_tenant_connection(&tenant_usage, tenant, &quotas) {
                                    Ok(guard) => guard,
                                    Err(()) => {
                                        write_response(
                                            stream,
                                            &Response::Error {
                                                id: None,
                                                message: "tenant connection quota exceeded"
                                                    .to_owned(),
                                            },
                                        )?;
                                        continue;
                                    }
                                }
                            }
                            None => None,
                        };
                        auth_limiter.lock().succeeded(peer);
                        session = Some(selected.clone());
                        _tenant_guard = guard;
                        write_response(
                            stream,
                            &Response::Authenticated {
                                user: selected.user().to_owned(),
                            },
                        )?;
                    } else {
                        failed_authentications = failed_authentications.saturating_add(1);
                        metrics.authentication_failed();
                        write_response(
                            stream,
                            &Response::Error {
                                id: None,
                                message: "authentication failed".to_owned(),
                            },
                        )?;
                        if failed_authentications >= 3 {
                            return Ok(());
                        }
                        if !auth_limiter.lock().failed(peer) {
                            return Ok(());
                        }
                    }
                }
                Request::StartScram { user, client_first } => {
                    if pending_scram.is_some() {
                        write_response(
                            stream,
                            &Response::Error {
                                id: None,
                                message: "a SCRAM exchange is already in progress".to_owned(),
                            },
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
                        write_response(
                            stream,
                            &Response::Error {
                                id: None,
                                message: "authentication failed".to_owned(),
                            },
                        )?;
                        if !auth_limiter.lock().failed(peer) {
                            return Ok(());
                        }
                        continue;
                    };
                    let Some(client_nonce) = scram_attribute(&client_first, "r") else {
                        failed_authentications = failed_authentications.saturating_add(1);
                        metrics.authentication_failed();
                        write_response(
                            stream,
                            &Response::Error {
                                id: None,
                                message: "authentication failed".to_owned(),
                            },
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
                    write_response(stream, &Response::ScramChallenge { server_first })?;
                }
                Request::ScramProof {
                    proof,
                    client_final,
                } => {
                    let Some(pending) = pending_scram.take() else {
                        write_response(
                            stream,
                            &Response::Error {
                                id: None,
                                message: "no SCRAM exchange is in progress".to_owned(),
                            },
                        )?;
                        continue;
                    };
                    let nonce_matches = scram_attribute(&client_final, "r")
                        .is_some_and(|nonce| nonce == pending.combined_nonce);
                    let channel_matches = scram_attribute(&client_final, "c") == Some("biws");
                    if !nonce_matches || !channel_matches {
                        failed_authentications = failed_authentications.saturating_add(1);
                        metrics.authentication_failed();
                        write_response(
                            stream,
                            &Response::Error {
                                id: None,
                                message: "authentication failed".to_owned(),
                            },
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
                        write_response(
                            stream,
                            &Response::Error {
                                id: None,
                                message: "authentication failed".to_owned(),
                            },
                        )?;
                        if !auth_limiter.lock().failed(peer) {
                            return Ok(());
                        }
                        continue;
                    };
                    let quotas = configuration.read().tenant_quotas.clone();
                    let guard = match pending.identity.tenant {
                        Some(tenant) => {
                            match acquire_tenant_connection(&tenant_usage, tenant, &quotas) {
                                Ok(guard) => guard,
                                Err(()) => {
                                    write_response(
                                        stream,
                                        &Response::Error {
                                            id: None,
                                            message: "tenant connection quota exceeded".to_owned(),
                                        },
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
                    auth_limiter.lock().succeeded(peer);
                    session = Some(selected);
                    _tenant_guard = guard;
                    write_response(
                        stream,
                        &Response::ScramAuthenticated {
                            user: pending.identity.user,
                            server_final: format!("v={server_signature}"),
                        },
                    )?;
                }
                _ => {
                    write_response(
                        stream,
                        &Response::Error {
                            id: None,
                            message: "authenticate before sending requests".to_owned(),
                        },
                    )?;
                }
            }
            continue;
        }
        let session = session.as_ref().expect("the session was checked");
        match request {
            Request::Authenticate { .. }
            | Request::StartScram { .. }
            | Request::ScramProof { .. } => {
                write_response(
                    stream,
                    &Response::Error {
                        id: None,
                        message: "this connection is already authenticated".to_owned(),
                    },
                )?;
            }
            Request::Ping => write_response(stream, &Response::Pong)?,
            Request::Cancel { id } => {
                let found = {
                    let registry = cancellations.lock();
                    match registry.get(&(connection_id, id)) {
                        Some(token) => {
                            token.cancel();
                            true
                        }
                        None => false,
                    }
                };
                write_response(stream, &Response::Cancelled { id, found })?;
            }
            Request::Query {
                id,
                sql,
                parameters,
            } => {
                let quotas = configuration.read().tenant_quotas.clone();
                let _query_guard = match session.tenant() {
                    Some(tenant) => match acquire_tenant_query(&tenant_usage, tenant, &quotas) {
                        Ok(guard) => guard,
                        Err(()) => {
                            write_response(
                                stream,
                                &Response::Error {
                                    id: Some(id),
                                    message: "tenant active-query quota exceeded".to_owned(),
                                },
                            )?;
                            metrics.query(Duration::ZERO, false, true);
                            continue;
                        }
                    },
                    None => None,
                };
                let token = CancellationToken::new();
                if cancellations
                    .lock()
                    .insert((connection_id, id), token.clone())
                    .is_some()
                {
                    write_response(
                        stream,
                        &Response::Error {
                            id: Some(id),
                            message: "a query with this identifier is already running".to_owned(),
                        },
                    )?;
                    metrics.query(Duration::ZERO, false, true);
                    continue;
                }
                let span = tracing::info_span!(
                    "sonicwire.query",
                    query_id = id,
                    connection_id,
                    user = session.user(),
                    tenant = session.tenant().unwrap_or(0)
                );
                let _entered = span.enter();
                let started = Instant::now();
                let result =
                    database.execute_with_as_cancellable(session, &sql, &parameters, &token);
                cancellations.lock().remove(&(connection_id, id));
                let cancelled = result
                    .as_ref()
                    .err()
                    .is_some_and(|error| error.to_string().contains("cancelled"));
                let failed = result.is_err();
                metrics.query(started.elapsed(), cancelled, failed);
                match result {
                    Ok(result) => {
                        let columns = result
                            .columns
                            .iter()
                            .map(|column| Column {
                                name: column.name.clone(),
                                data_type: format!("{:?}", column.data_type),
                            })
                            .collect();
                        write_response(
                            stream,
                            &Response::Result {
                                id,
                                columns,
                                rows: result.rows,
                                affected: result.affected,
                                message: result.message,
                            },
                        )?;
                    }
                    Err(error) => {
                        write_response(
                            stream,
                            &Response::Error {
                                id: Some(id),
                                message: bounded_error(&error.to_string()),
                            },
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

fn send_response<W: Write>(
    stream: &mut W,
    response: &Response,
    metrics: &Metrics,
) -> io::Result<()> {
    let body = encode_response(response)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.to_string()))?;
    protocol::write_frame(stream, &body)?;
    metrics.bytes_out(body.len().saturating_add(protocol::HEADER_BYTES));
    Ok(())
}

fn authenticate(configuration: &RwLock<ServerConfig>, token: &str) -> Option<ClientIdentity> {
    configuration
        .read()
        .tokens
        .iter()
        .find(|identity| constant_time_equal(identity.token.as_bytes(), token.as_bytes()))
        .cloned()
}

fn scram_attribute<'a>(message: &'a str, key: &str) -> Option<&'a str> {
    message.split(',').find_map(|part| {
        part.strip_prefix(key)
            .and_then(|rest| rest.strip_prefix('='))
    })
}

fn constant_time_equal(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut difference = 0u8;
    for (left, right) in left.iter().zip(right) {
        difference |= left ^ right;
    }
    difference == 0
}

fn bounded_error(message: &str) -> String {
    message.chars().take(512).collect()
}

fn load_tls(network: &NetworkConfig) -> Result<Option<Arc<rustls::ServerConfig>>> {
    if !network.tls_enabled {
        return Ok(None);
    }
    let certificate_path = network.tls_cert_path.as_deref().ok_or_else(|| {
        SonicError::Config(sonic_core::error::ConfigError::Invalid(
            "TLS is enabled but no certificate path is configured".to_owned(),
        ))
    })?;
    let key_path = network.tls_key_path.as_deref().ok_or_else(|| {
        SonicError::Config(sonic_core::error::ConfigError::Invalid(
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
            SonicError::Config(sonic_core::error::ConfigError::Invalid(
                "mTLS is enabled but no CA path is configured".to_owned(),
            ))
        })?;
        let mut roots = RootCertStore::empty();
        for certificate in read_certificates(Path::new(ca_path))? {
            roots.add(certificate).map_err(|error| {
                SonicError::Config(sonic_core::error::ConfigError::Invalid(format!(
                    "a client CA certificate is invalid: {error}"
                )))
            })?;
        }
        let verifier = WebPkiClientVerifier::builder(Arc::new(roots))
            .build()
            .map_err(|error| {
                SonicError::Config(sonic_core::error::ConfigError::Invalid(format!(
                    "the client certificate verifier cannot be built: {error}"
                )))
            })?;
        builder.with_client_cert_verifier(verifier)
    } else {
        builder.with_no_client_auth()
    };
    let configuration = builder
        .with_single_cert(certificates, key)
        .map_err(|error| {
            SonicError::Config(sonic_core::error::ConfigError::Invalid(format!(
                "the TLS certificate and key do not form a usable pair: {error}"
            )))
        })?;
    Ok(Some(Arc::new(configuration)))
}

fn read_certificates(path: &Path) -> Result<Vec<rustls::pki_types::CertificateDer<'static>>> {
    rustls::pki_types::CertificateDer::pem_file_iter(path)
        .map_err(|error| {
            SonicError::Config(sonic_core::error::ConfigError::Invalid(format!(
                "the TLS certificate cannot be read: {error}"
            )))
        })?
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|error| {
            SonicError::Config(sonic_core::error::ConfigError::Invalid(format!(
                "the TLS certificate is not valid PEM: {error}"
            )))
        })
}

fn read_private_key(path: &Path) -> Result<rustls::pki_types::PrivateKeyDer<'static>> {
    rustls::pki_types::PrivateKeyDer::from_pem_file(path).map_err(|error| {
        SonicError::Config(sonic_core::error::ConfigError::Invalid(format!(
            "the TLS private key is not valid PEM: {error}"
        )))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::HEADER_BYTES;

    #[test]
    fn a_token_comparison_does_not_short_circuit_on_length() {
        assert!(constant_time_equal(b"secret", b"secret"));
        assert!(!constant_time_equal(b"secret", b"secreT"));
        assert!(!constant_time_equal(b"secret", b"secret-longer"));
    }

    #[test]
    fn an_authentication_limiter_refuses_after_the_bound_and_resets_on_success() {
        let peer = IpAddr::V4(std::net::Ipv4Addr::LOCALHOST);
        let mut limiter = AuthFailureLimiter::new(2, Duration::from_secs(60));
        assert!(limiter.failed(peer));
        assert!(limiter.failed(peer));
        assert!(!limiter.failed(peer));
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
