//! Authenticated gRPC surface over HTTP/2.
//!
//! The listener exists so that a typed, schema-aware client can run a
//! statement without speaking SpydWire JSON or HTTP. It is deliberately
//! small:
//!
//! - `Spyddb.Execute` runs one statement and returns its complete result.
//! - `Spyddb.Query` returns only rows, truncated at a row ceiling.
//! - `Spyddb.Health` is the unauthenticated liveness and readiness probe.
//! - `Spyddb.Cancel` stops a statement the caller started.
//!
//! Every call other than `Health` needs `authorization: Bearer <token>` in the
//! gRPC metadata. That token is looked up in the same credential table as
//! SpydWire and the HTTP API, selects the same [`Session`], and is charged to
//! the same per-peer failure limiter. Authorisation, row policies, tenant
//! boundaries, audit records, and query limits therefore come from the engine
//! rather than from this module: the transport has no privileged path.
//!
//! Cancellation, admission quotas, and the metrics and trace records are
//! shared with the HTTP listener. A statement runs on a blocking worker through
//! `Database::execute_with_as_cancellable`, and the cancellation token is
//! cancelled when the call's deadline expires or when the client disconnects
//! before the statement finishes.
//!
//! TLS is not negotiated here. [`start`] receives the `rustls::ServerConfig`
//! that [`crate::load_tls_with_alpn`] built from the server's certificate,
//! private key, and client-verifier policy; only the ALPN offer differs,
//! because HTTP/2 needs `h2`.

#![allow(clippy::result_large_err)] // `tonic::Status` is the trait's error type.

use std::io;
use std::net::{SocketAddr, ToSocketAddrs};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::task::{Context as TaskContext, Poll};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use parking_lot::{Mutex, RwLock};
use spyd_core::error::{ConfigError, QueryError, SecurityError, StorageError};
use spyd_core::types::bits::BitString;
use spyd_core::types::datum::{CompositeValue, Value as EngineValue};
use spyd_core::types::network::{Cidr, Inet, Macaddr};
use spyd_core::types::xml::Xml;
use spyd_core::{SpydError, SpydResult as Result};
use spyd_query::{CancellationToken, QueryResult};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::{mpsc, watch};
use tokio_stream::wrappers::ReceiverStream;
use tonic::metadata::MetadataValue;
use tonic::transport::server::{Connected, TcpConnectInfo};
use tonic::{Request, Response, Status};

use crate::metrics::Metrics;
use crate::{
    ActiveGuard, AuthFailureLimiter, ClientIdentity, Databases, QueryCancellations, RunningQuery,
    ServerConfig, TenantUsageMap, WorkloadUsageMap, acquire_tenant_query, acquire_workload_query,
    authenticate, bounded_error, workload_of,
};

/// The generated messages and service stubs for `proto/spyddb/v1`.
#[allow(clippy::all, missing_docs)]
pub mod pb {
    tonic::include_proto!("spyddb.v1");
}

/// The largest statement the gRPC surface accepts, matching the HTTP API.
const MAX_STATEMENT_BYTES: usize = 1024 * 1024;

/// Connections waiting for a worker before the accept loop blocks.
const ACCEPT_QUEUE: usize = 64;

/// Worker threads in the gRPC runtime. Statements run on blocking workers, so
/// these threads mainly drive HTTP/2 framing and codecs.
const WORKER_THREADS: usize = 2;

/// How long a drain waits for the accept loop to release the listener.
const ACCEPT_STOP_WAIT: Duration = Duration::from_secs(2);
/// How long an established gRPC connection may keep serving after a drain
/// stops new connections. A `shutdown` ends the wait early, so this only bounds
/// how long a connection that never finishes can outlive a drain.
const DRAIN_GRACE: Duration = Duration::from_secs(30);

/// How long a shutdown waits for the runtime to finish in-flight calls.
const RUNTIME_STOP_WAIT: Duration = Duration::from_secs(5);

/// How long a shutdown waits for blocking workers after cancelling them.
const BLOCKING_GRACE: Duration = Duration::from_secs(1);

/// Interval of the HTTP/2 and TCP keepalives on a gRPC connection.
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(30);

/// How long a peer may stay silent after a keepalive before the connection is
/// closed.
const KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(10);

/// Concurrent calls one gRPC connection may have in flight.
const MAX_CONCURRENT_STREAMS: u32 = 256;

/// State shared by every gRPC connection.
pub(crate) struct GrpcContext {
    pub(crate) databases: Arc<Databases>,
    pub(crate) configuration: Arc<RwLock<ServerConfig>>,
    pub(crate) draining: Arc<AtomicBool>,
    pub(crate) active: Arc<AtomicUsize>,
    pub(crate) metrics: Arc<Metrics>,
    pub(crate) otlp: Option<Arc<crate::otlp::OtlpExporter>>,
    pub(crate) otlp_sampler: Arc<crate::otlp_ingest::TailSampler>,
    pub(crate) tenant_usage: Arc<Mutex<TenantUsageMap>>,
    pub(crate) workload_usage: Arc<Mutex<WorkloadUsageMap>>,
    pub(crate) auth_limiter: Arc<Mutex<AuthFailureLimiter>>,
    pub(crate) allowlist: Arc<crate::NetworkAllowlist>,
    pub(crate) identity: crate::Identity,
    /// The registry the HTTP listener also uses, so a query identifier is
    /// unique across both surfaces.
    pub(crate) cancellations: QueryCancellations,
    /// The allocator the HTTP listener also uses.
    pub(crate) next_query: Arc<AtomicU64>,
    /// The bounded pool every statement runs through.
    pub(crate) pool: Arc<spyd_query::pool::StatementPool>,
    pub(crate) started: Instant,
}

/// The bound gRPC listener and the runtime that serves it.
pub(crate) struct GrpcServer {
    address: SocketAddr,
    stop: watch::Sender<bool>,
    /// Set by `shutdown` to end the post-drain grace at once, so a connection
    /// that never finishes cannot hold the process open.
    force: watch::Sender<bool>,
    accept_done: Mutex<Option<std::sync::mpsc::Receiver<()>>>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl GrpcServer {
    /// The address the listener is bound to.
    pub(crate) fn address(&self) -> SocketAddr {
        self.address
    }

    /// Stop accepting connections and wait until the listener is closed.
    ///
    /// Established connections finish their in-flight calls, exactly as a
    /// drain of the SpydWire or HTTP listener behaves. Calling this more than
    /// once is harmless.
    pub(crate) fn drain(&self) {
        self.stop.send_replace(true);
        if let Some(done) = self.accept_done.lock().take() {
            let _ = done.recv_timeout(ACCEPT_STOP_WAIT);
        }
    }

    /// Stop accepting, let the runtime finish, and join its thread.
    ///
    /// A connection that never finishes cannot hold the process open forever:
    /// the wait is bounded, and a runtime that outlives it is detached with a
    /// warning instead of blocking shutdown.
    pub(crate) fn shutdown(&self) {
        self.drain();
        // A drain leaves established connections serving for a grace window;
        // a shutdown does not wait for it.
        self.force.send_replace(true);
        let Some(thread) = self.thread.lock().take() else {
            return;
        };
        let deadline = Instant::now() + RUNTIME_STOP_WAIT;
        while !thread.is_finished() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(5));
        }
        if thread.is_finished() {
            let _ = thread.join();
        } else {
            tracing::warn!("the gRPC runtime did not stop within its grace period");
        }
    }
}

/// Bind and serve the gRPC listener.
///
/// The listener is only created when `grpc_bind` is configured. Plaintext is
/// refused off a loopback address, and the same `max_connections` ceiling as
/// every other listener applies.
pub(crate) fn start(
    bind: &str,
    tls: Option<Arc<rustls::ServerConfig>>,
    context: GrpcContext,
    maximum_connections: usize,
) -> Result<GrpcServer> {
    {
        let configuration = context.configuration.read();
        if configuration.grpc_max_request_bytes == 0 {
            return Err(SpydError::InvalidArgument(
                "grpc_max_request_bytes must be positive".to_owned(),
            ));
        }
        if configuration.grpc_max_response_bytes == 0 {
            return Err(SpydError::InvalidArgument(
                "grpc_max_response_bytes must be positive".to_owned(),
            ));
        }
        if configuration.grpc_max_rows == 0 {
            return Err(SpydError::InvalidArgument(
                "grpc_max_rows must be positive".to_owned(),
            ));
        }
        if configuration.grpc_request_timeout.is_zero() {
            return Err(SpydError::InvalidArgument(
                "grpc_request_timeout must be positive".to_owned(),
            ));
        }
    }
    let address = bind
        .to_socket_addrs()
        .map_err(|error| {
            SpydError::InvalidArgument(format!("the gRPC bind address is invalid: {error}"))
        })?
        .next()
        .ok_or_else(|| {
            SpydError::InvalidArgument("the gRPC bind address resolves to nothing".to_owned())
        })?;
    if !address.ip().is_loopback() && tls.is_none() {
        return Err(SpydError::InvalidArgument(
            "plaintext gRPC is only allowed on a loopback address".to_owned(),
        ));
    }
    let listener = std::net::TcpListener::bind(address).map_err(|error| {
        SpydError::InvalidArgument(format!("the gRPC listener cannot bind: {error}"))
    })?;
    listener.set_nonblocking(true).map_err(SpydError::Io)?;
    let address = listener.local_addr().map_err(SpydError::Io)?;
    let (stop, stop_rx) = watch::channel(false);
    let (force, force_rx) = watch::channel(false);
    let (done, done_rx) = std::sync::mpsc::sync_channel(1);
    let context = Arc::new(context);
    let service = Service {
        context: Arc::clone(&context),
    };
    let thread = thread::Builder::new()
        .name("spyd-grpc".to_owned())
        .spawn(move || {
            let runtime = match tokio::runtime::Builder::new_multi_thread()
                .worker_threads(WORKER_THREADS)
                .thread_name("spyd-grpc-worker")
                .enable_all()
                .build()
            {
                Ok(runtime) => runtime,
                Err(error) => {
                    tracing::error!(%error, "the gRPC runtime cannot start");
                    return;
                }
            };
            let done = done;
            runtime.block_on(serve(
                listener,
                tls,
                service,
                maximum_connections,
                stop_rx,
                force_rx,
                done,
            ));
            // Blocking statement workers were cancelled by the caller; give
            // them a moment to observe the token before the thread exits.
            runtime.shutdown_timeout(BLOCKING_GRACE);
        })
        .map_err(|error| {
            SpydError::Internal(format!("the gRPC listener thread cannot start: {error}"))
        })?;
    Ok(GrpcServer {
        address,
        stop,
        force,
        accept_done: Mutex::new(Some(done_rx)),
        thread: Mutex::new(Some(thread)),
    })
}

/// Serve connections until the stop signal is observed.
async fn serve(
    listener: std::net::TcpListener,
    tls: Option<Arc<rustls::ServerConfig>>,
    service: Service,
    maximum_connections: usize,
    stop: watch::Receiver<bool>,
    force: watch::Receiver<bool>,
    done: std::sync::mpsc::SyncSender<()>,
) {
    let listener = match tokio::net::TcpListener::from_std(listener) {
        Ok(listener) => listener,
        Err(error) => {
            tracing::error!(%error, "the gRPC listener cannot be registered");
            let _ = done.try_send(());
            return;
        }
    };
    let context = Arc::clone(&service.context);
    let (connections, incoming) =
        mpsc::channel::<std::result::Result<PeerStream, io::Error>>(ACCEPT_QUEUE);
    // `accept_loop` owns one sender, and the receiver would report the end of
    // the incoming stream — and so stop the whole HTTP/2 server — the moment
    // the accept loop stops. Keeping a sender here is what makes a drain stop
    // *accepting* without closing established connections.
    let keepalive = connections.clone();
    let accept = tokio::spawn(accept_loop(
        listener,
        tls,
        connections,
        Arc::clone(&context),
        maximum_connections,
        stop.clone(),
        done,
    ));
    let mut signal = stop;
    let mut forced = force;
    // A drain stops *accepting*. `accept_loop` closes the listener when the
    // first signal arrives; the HTTP/2 server is told to stop only after the
    // grace window (or at once on `shutdown`), so an already-connected client
    // can finish the call it has in flight — the same contract the SpydWire
    // and HTTP listeners keep.
    let shutdown = async move {
        if !*signal.borrow() {
            let _ = signal.changed().await;
        }
        tokio::select! {
            _ = tokio::time::sleep(DRAIN_GRACE) => {}
            _ = async {
                if !*forced.borrow() {
                    let _ = forced.changed().await;
                }
            } => {}
        }
    };
    // The codec bounds are read once, when the listener starts; the query
    // limits are read per call, so a reload reaches them without a restart.
    let (max_request, max_response) = {
        let configuration = context.configuration.read();
        (
            configuration.grpc_max_request_bytes,
            configuration.grpc_max_response_bytes,
        )
    };
    let server = pb::spyddb_server::SpyddbServer::new(service.clone())
        .max_decoding_message_size(max_request)
        .max_encoding_message_size(max_response);
    let trace_srv = crate::otlp_ingest::proto::collector::trace::v1::trace_service_server::TraceServiceServer::new(service.clone())
        .max_decoding_message_size(max_request)
        .max_encoding_message_size(max_response);
    let metrics_srv = crate::otlp_ingest::proto::collector::metrics::v1::metrics_service_server::MetricsServiceServer::new(service.clone())
        .max_decoding_message_size(max_request)
        .max_encoding_message_size(max_response);
    let logs_srv = crate::otlp_ingest::proto::collector::logs::v1::logs_service_server::LogsServiceServer::new(service)
        .max_decoding_message_size(max_request)
        .max_encoding_message_size(max_response);
    let result = tonic::transport::Server::builder()
        // A peer that vanishes must not hold a connection forever: HTTP/2
        // PINGs detect it, and TC keepalives detect a silently dropped path.
        .http2_keepalive_interval(Some(KEEPALIVE_INTERVAL))
        .http2_keepalive_timeout(Some(KEEPALIVE_TIMEOUT))
        .tcp_keepalive(Some(KEEPALIVE_INTERVAL))
        .max_concurrent_streams(MAX_CONCURRENT_STREAMS)
        .add_service(server)
        .add_service(trace_srv)
        .add_service(metrics_srv)
        .add_service(logs_srv)
        .serve_with_incoming_shutdown(ReceiverStream::new(incoming), shutdown)
        .await;
    if let Err(error) = result {
        tracing::error!(%error, "the gRPC listener stopped with an error");
    }
    accept.abort();
    let _ = accept.await;
    drop(keepalive);
}

/// Accept connections, apply the allowlist and connection ceiling, and hand
/// established streams to the HTTP/2 server.
///
/// A failed TLS handshake is logged and skipped; it must not stop the listener.
#[allow(clippy::too_many_arguments)]
async fn accept_loop(
    listener: tokio::net::TcpListener,
    tls: Option<Arc<rustls::ServerConfig>>,
    connections: mpsc::Sender<std::result::Result<PeerStream, io::Error>>,
    context: Arc<GrpcContext>,
    maximum_connections: usize,
    mut stop: watch::Receiver<bool>,
    done: std::sync::mpsc::SyncSender<()>,
) {
    loop {
        tokio::select! {
            _ = stop.changed() => break,
            accepted = listener.accept() => {
                let Ok((stream, peer)) = accepted else {
                    break;
                };
                if !context.allowlist.allows(peer.ip()) {
                    continue;
                }
                if context.active.load(Ordering::Acquire) >= maximum_connections {
                    tracing::debug!(%peer, "the gRPC connection ceiling was reached");
                    continue;
                }
                let local = stream.local_addr().ok();
                let tls = tls.clone();
                let connections = connections.clone();
                let context = Arc::clone(&context);
                tokio::spawn(async move {
                    let guard = ActiveGuard::new(&context.active, &context.metrics);
                    let io: Box<dyn AsyncIo> = match tls {
                        Some(configuration) => {
                            match tokio_rustls::TlsAcceptor::from(configuration)
                                .accept(stream)
                                .await
                            {
                                Ok(stream) => Box::new(stream),
                                Err(error) => {
                                    tracing::debug!(%peer, %error, "a gRPC TLS handshake failed");
                                    return;
                                }
                            }
                        }
                        None => Box::new(stream),
                    };
                    let _ = connections
                        .send(Ok(PeerStream {
                            io,
                            peer,
                            local,
                            _guard: guard,
                        }))
                        .await;
                });
            }
        }
    }
    let _ = done.try_send(());
}

/// An accepted connection, after any TLS handshake.
trait AsyncIo: AsyncRead + AsyncWrite + Unpin + Send {}

impl<T: AsyncRead + AsyncWrite + Unpin + Send> AsyncIo for T {}

/// One established connection with the metadata the service needs.
///
/// The connection counts against `active` and the metrics of the server for
/// exactly as long as the HTTP/2 server holds it, and the peer address is
/// published as [`TcpConnectInfo`], which tonic exposes through
/// [`Request::remote_addr`](tonic::Request::remote_addr).
struct PeerStream {
    io: Box<dyn AsyncIo>,
    peer: SocketAddr,
    local: Option<SocketAddr>,
    _guard: ActiveGuard,
}

impl AsyncRead for PeerStream {
    fn poll_read(
        self: Pin<&mut Self>,
        context: &mut TaskContext<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.get_mut().io).poll_read(context, buffer)
    }
}

impl AsyncWrite for PeerStream {
    fn poll_write(
        self: Pin<&mut Self>,
        context: &mut TaskContext<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut *self.get_mut().io).poll_write(context, buffer)
    }

    fn poll_flush(self: Pin<&mut Self>, context: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.get_mut().io).poll_flush(context)
    }

    fn poll_shutdown(self: Pin<&mut Self>, context: &mut TaskContext<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut *self.get_mut().io).poll_shutdown(context)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        context: &mut TaskContext<'_>,
        buffers: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut *self.get_mut().io).poll_write_vectored(context, buffers)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }
}

impl Connected for PeerStream {
    type ConnectInfo = TcpConnectInfo;

    fn connect_info(&self) -> TcpConnectInfo {
        TcpConnectInfo {
            local_addr: self.local,
            remote_addr: Some(self.peer),
        }
    }
}

/// The generated service implementation.
#[derive(Clone)]
struct Service {
    context: Arc<GrpcContext>,
}

/// One statement that ran to completion.
struct Outcome {
    query_id: u64,
    result: QueryResult,
    elapsed: Duration,
}

/// Removes a statement from the cancellation registry, cancelling it when the
/// call is abandoned before the engine answers.
struct Registration {
    cancellations: QueryCancellations,
    query_id: u64,
    token: CancellationToken,
    live: bool,
}

impl Registration {
    fn new(
        cancellations: QueryCancellations,
        query_id: u64,
        token: CancellationToken,
    ) -> Registration {
        Registration {
            cancellations,
            query_id,
            token,
            live: true,
        }
    }

    /// The statement finished on its own; stop owning the identifier.
    fn finish(&mut self) {
        self.live = false;
        self.cancellations.lock().remove(&self.query_id);
    }

    /// Ask the engine to stop, then stop owning the identifier.
    fn cancel(&mut self) {
        self.token.cancel();
        self.finish();
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        if self.live {
            self.cancel();
        }
    }
}

impl Service {
    /// Resolve the bearer token in the request metadata to a session table
    /// entry. The failure path is charged to the shared per-peer limiter.
    fn authenticate<T>(&self, request: &Request<T>) -> std::result::Result<ClientIdentity, Status> {
        let peer = request.remote_addr().map(|address| address.ip());
        let Some(header) = request.metadata().get("authorization") else {
            self.context.metrics.authentication_failed();
            return Err(error_status(
                tonic::Code::Unauthenticated,
                "authentication_failed",
                "a bearer token is required",
                None,
            ));
        };
        let Ok(header) = header.to_str() else {
            self.context.metrics.authentication_failed();
            return Err(error_status(
                tonic::Code::Unauthenticated,
                "authentication_failed",
                "the authorization metadata is not ASCII",
                None,
            ));
        };
        let Some(token) = bearer(header) else {
            self.context.metrics.authentication_failed();
            return Err(error_status(
                tonic::Code::Unauthenticated,
                "authentication_failed",
                "the authorization scheme must be Bearer",
                None,
            ));
        };
        if let Some(identity) = authenticate(
            &self.context.configuration,
            Some(&self.context.identity),
            token,
        ) {
            if let Some(peer) = peer {
                self.context.auth_limiter.lock().succeeded(peer);
            }
            return Ok(identity);
        }
        self.context.metrics.authentication_failed();
        let allowed = match peer {
            Some(peer) => self.context.auth_limiter.lock().failed(peer),
            None => true,
        };
        if allowed {
            Err(error_status(
                tonic::Code::Unauthenticated,
                "authentication_failed",
                "authentication failed",
                None,
            ))
        } else {
            Err(error_status(
                tonic::Code::ResourceExhausted,
                "too_many_attempts",
                "too many authentication failures; retry later",
                None,
            ))
        }
    }

    /// A new call is refused once the server started draining, on the same
    /// rule as the HTTP API's `503`.
    fn ensure_serving(&self) -> std::result::Result<(), Status> {
        if self.context.draining.load(Ordering::Acquire) {
            return Err(error_status(
                tonic::Code::Unavailable,
                "draining",
                "the server is draining",
                None,
            ));
        }
        Ok(())
    }

    /// Run one statement for `identity`.
    async fn run(
        &self,
        identity: &ClientIdentity,
        sql: &str,
        parameters: Vec<EngineValue>,
        requested_query_id: u64,
        database_name: &str,
    ) -> std::result::Result<Outcome, Status> {
        if sql.trim().is_empty() {
            return Err(Status::invalid_argument("`sql` must not be empty"));
        }
        if sql.len() > MAX_STATEMENT_BYTES {
            return Err(Status::resource_exhausted(
                "the statement exceeds one mebibyte",
            ));
        }
        let database_name = if database_name.is_empty() {
            self.context.databases.default_name()
        } else {
            database_name
        };
        let Some(database) = self.context.databases.database_for(database_name) else {
            return Err(error_status(
                tonic::Code::NotFound,
                "database_not_found",
                format!("database `{database_name}` does not exist"),
                None,
            ));
        };
        let quotas = self.context.configuration.read().tenant_quotas.clone();
        let _tenant_query = match identity.tenant {
            Some(tenant) => match acquire_tenant_query(&self.context.tenant_usage, tenant, &quotas)
            {
                Ok(guard) => guard,
                Err(()) => {
                    return Err(error_status(
                        tonic::Code::ResourceExhausted,
                        "tenant_query_limit",
                        "the tenant active-query quota is exhausted",
                        None,
                    ));
                }
            },
            None => None,
        };
        let mut session = identity.session();
        session = session.with_database_name(database_name);
        let workload_quotas = self.context.configuration.read().workload_quotas.clone();
        let _workload_query = match workload_of(&session) {
            Some(workload) => {
                match acquire_workload_query(
                    &self.context.workload_usage,
                    workload,
                    &workload_quotas,
                ) {
                    Ok(guard) => guard,
                    Err(()) => {
                        return Err(error_status(
                            tonic::Code::ResourceExhausted,
                            "workload_query_limit",
                            "the workload active-query quota is exhausted",
                            None,
                        ));
                    }
                }
            }
            None => None,
        };
        let query_id = if requested_query_id == 0 {
            self.context.next_query.fetch_add(1, Ordering::Relaxed)
        } else {
            requested_query_id
        };
        let token = CancellationToken::new();
        {
            let mut cancellations = self.context.cancellations.lock();
            if cancellations.contains_key(&query_id) {
                return Err(error_status(
                    tonic::Code::AlreadyExists,
                    "query_id_in_use",
                    "another statement is already using this query_id",
                    Some(query_id),
                ));
            }
            cancellations.insert(
                query_id,
                RunningQuery {
                    tenant: identity.tenant,
                    user: identity.user.clone(),
                    token: token.clone(),
                },
            );
        }
        let mut registration = Registration::new(
            Arc::clone(&self.context.cancellations),
            query_id,
            token.clone(),
        );
        let timeout = self.context.configuration.read().grpc_request_timeout;
        let started = Instant::now();
        let trace_started = crate::otlp::now_unix_nanos();
        let statement = sql.to_owned();
        let worker = Arc::clone(&database);
        let worker_token = token.clone();
        let pool = Arc::clone(&self.context.pool);
        // The acquire happens inside the blocking task, because it waits: a
        // wait on the async runtime's thread would stall every other call.
        let task = tokio::task::spawn_blocking(move || {
            let _slot = pool.acquire(false, &worker_token).map_err(|refused| {
                SpydError::InvalidArgument(
                    refused.message(pool.waiting(), pool.config().queue_timeout),
                )
            })?;
            worker.execute_with_as_cancellable(&session, &statement, &parameters, &worker_token)
        });
        let elapsed;
        let result = match tokio::time::timeout(timeout, task).await {
            Ok(Ok(result)) => {
                elapsed = started.elapsed();
                result
            }
            Ok(Err(error)) => {
                registration.finish();
                self.context.metrics.query(started.elapsed(), false, true);
                tracing::error!(%error, "a gRPC statement worker failed");
                return Err(error_status(
                    tonic::Code::Internal,
                    "internal_error",
                    "the statement failed",
                    Some(query_id),
                ));
            }
            Err(_) => {
                // The engine checks the token at the same points it checks a
                // deadline, so cancelling releases the statement.
                registration.cancel();
                let elapsed = started.elapsed();
                self.context.metrics.query(elapsed, true, true);
                self.record_span(identity, query_id, trace_started, true);
                return Err(error_status(
                    tonic::Code::DeadlineExceeded,
                    "deadline_exceeded",
                    format!(
                        "the statement exceeded grpc_request_timeout ({} ms)",
                        timeout.as_millis()
                    ),
                    Some(query_id),
                ));
            }
        };
        registration.finish();
        let cancelled = matches!(&result, Err(SpydError::Query(QueryError::Cancelled)));
        let failed = result.is_err();
        self.context.metrics.query(elapsed, cancelled, failed);
        self.record_span(identity, query_id, trace_started, failed);
        match result {
            Ok(result) => Ok(Outcome {
                query_id,
                result,
                elapsed,
            }),
            Err(error) => Err(statement_status(&error, query_id)),
        }
    }

    fn record_span(&self, identity: &ClientIdentity, query_id: u64, started: u64, failed: bool) {
        if let Some(otlp) = self.context.otlp.as_ref() {
            otlp.record_span(
                "grpc.query",
                vec![
                    ("query_id".to_owned(), query_id.to_string()),
                    ("user".to_owned(), identity.user.clone()),
                    (
                        "tenant".to_owned(),
                        identity
                            .tenant
                            .map(|tenant| tenant.to_string())
                            .unwrap_or_default(),
                    ),
                ],
                started,
                crate::otlp::now_unix_nanos(),
                failed,
            );
        }
    }

    /// Refuse a response that would exceed the configured bound, with a
    /// message that says which setting to raise.
    fn check_response_size(&self, encoded: usize) -> std::result::Result<(), Status> {
        let limit = self.context.configuration.read().grpc_max_response_bytes;
        if encoded > limit {
            return Err(error_status(
                tonic::Code::ResourceExhausted,
                "response_too_large",
                format!(
                    "the result encodes to {encoded} bytes, above grpc_max_response_bytes ({limit}); narrow the statement or raise the limit"
                ),
                None,
            ));
        }
        Ok(())
    }
}

#[tonic::async_trait]
impl pb::spyddb_server::Spyddb for Service {
    async fn execute(
        &self,
        request: Request<pb::ExecuteRequest>,
    ) -> std::result::Result<Response<pb::ExecuteResponse>, Status> {
        let result = self.execute_inner(request).await;
        self.context.metrics.grpc_request(result.is_err());
        result
    }

    async fn query(
        &self,
        request: Request<pb::QueryRequest>,
    ) -> std::result::Result<Response<pb::QueryResponse>, Status> {
        let result = self.query_inner(request).await;
        self.context.metrics.grpc_request(result.is_err());
        result
    }

    async fn health(
        &self,
        _request: Request<pb::HealthRequest>,
    ) -> std::result::Result<Response<pb::HealthResponse>, Status> {
        let draining = self.context.draining.load(Ordering::Acquire);
        let response = pb::HealthResponse {
            status: if draining {
                "draining".to_owned()
            } else {
                "ok".to_owned()
            },
            ready: !draining,
            draining,
            active_requests: self.context.active.load(Ordering::Acquire) as u64,
            version: env!("CARGO_PKG_VERSION").to_owned(),
            uptime_seconds: self.context.started.elapsed().as_secs(),
            default_database: self.context.databases.default_name().to_owned(),
        };
        self.context.metrics.grpc_request(false);
        Ok(Response::new(response))
    }

    async fn cancel(
        &self,
        request: Request<pb::CancelRequest>,
    ) -> std::result::Result<Response<pb::CancelResponse>, Status> {
        let result = self.cancel_inner(request).await;
        self.context.metrics.grpc_request(result.is_err());
        result
    }

    async fn catalog(
        &self,
        request: Request<pb::CatalogRequest>,
    ) -> std::result::Result<Response<pb::CatalogResponse>, Status> {
        let result = self.catalog_inner(request).await;
        self.context.metrics.grpc_request(result.is_err());
        result
    }
}

impl Service {
    async fn run_otlp<F, T>(
        &self,
        identity: &ClientIdentity,
        database_name: &str,
        op: F,
    ) -> std::result::Result<T, Status>
    where
        F: FnOnce(
                Arc<spyd_query::Database>,
                spyd_query::security::Session,
                Arc<crate::otlp_ingest::TailSampler>,
            ) -> Result<T>
            + Send
            + 'static,
        T: Send + 'static,
    {
        let db_name = if database_name.is_empty() {
            self.context.databases.default_name()
        } else {
            database_name
        };
        let Some(database) = self.context.databases.database_for(db_name) else {
            return Err(error_status(
                tonic::Code::NotFound,
                "database_not_found",
                format!("database `{db_name}` does not exist"),
                None,
            ));
        };
        let mut session = identity.session();
        session = session.with_database_name(db_name);
        let sampler = Arc::clone(&self.context.otlp_sampler);
        let res = tokio::task::spawn_blocking(move || op(database, session, sampler))
            .await
            .map_err(|_| Status::internal("OTLP worker panicked"))?;
        res.map_err(|err| statement_status(&err, 0))
    }
}

#[tonic::async_trait]
impl crate::otlp_ingest::proto::collector::trace::v1::trace_service_server::TraceService
    for Service
{
    async fn export(
        &self,
        request: Request<
            crate::otlp_ingest::proto::collector::trace::v1::ExportTraceServiceRequest,
        >,
    ) -> std::result::Result<
        Response<crate::otlp_ingest::proto::collector::trace::v1::ExportTraceServiceResponse>,
        Status,
    > {
        let identity = self.authenticate(&request)?;
        self.ensure_serving()?;
        let db_name = request
            .metadata()
            .get("x-spyd-database")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_owned();
        let req = request.into_inner();
        let outcome = self
            .run_otlp(&identity, &db_name, move |database, session, sampler| {
                let spans = crate::otlp_ingest::normalize_proto_traces(&req);
                crate::otlp_ingest::ingest_spans(&database, &session, &sampler, spans)
            })
            .await;
        self.context.metrics.grpc_request(outcome.is_err());
        Ok(Response::new(crate::otlp_ingest::grpc_trace_response(
            outcome?,
        )))
    }
}

#[tonic::async_trait]
impl crate::otlp_ingest::proto::collector::metrics::v1::metrics_service_server::MetricsService
    for Service
{
    async fn export(
        &self,
        request: Request<
            crate::otlp_ingest::proto::collector::metrics::v1::ExportMetricsServiceRequest,
        >,
    ) -> std::result::Result<
        Response<crate::otlp_ingest::proto::collector::metrics::v1::ExportMetricsServiceResponse>,
        Status,
    > {
        let identity = self.authenticate(&request)?;
        self.ensure_serving()?;
        let db_name = request
            .metadata()
            .get("x-spyd-database")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_owned();
        let req = request.into_inner();
        let outcome = self
            .run_otlp(&identity, &db_name, move |database, session, _| {
                let metrics = crate::otlp_ingest::normalize_proto_metrics(&req);
                crate::otlp_ingest::ingest_metrics(&database, &session, metrics)
            })
            .await;
        self.context.metrics.grpc_request(outcome.is_err());
        let _ = outcome?;
        Ok(Response::new(crate::otlp_ingest::grpc_metrics_response(0)))
    }
}

#[tonic::async_trait]
impl crate::otlp_ingest::proto::collector::logs::v1::logs_service_server::LogsService for Service {
    async fn export(
        &self,
        request: Request<crate::otlp_ingest::proto::collector::logs::v1::ExportLogsServiceRequest>,
    ) -> std::result::Result<
        Response<crate::otlp_ingest::proto::collector::logs::v1::ExportLogsServiceResponse>,
        Status,
    > {
        let identity = self.authenticate(&request)?;
        self.ensure_serving()?;
        let db_name = request
            .metadata()
            .get("x-spyd-database")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_owned();
        let req = request.into_inner();
        let outcome = self
            .run_otlp(&identity, &db_name, move |database, session, _| {
                let logs = crate::otlp_ingest::normalize_proto_logs(&req);
                crate::otlp_ingest::ingest_logs(&database, &session, logs)
            })
            .await;
        self.context.metrics.grpc_request(outcome.is_err());
        let _ = outcome?;
        Ok(Response::new(crate::otlp_ingest::grpc_logs_response(0)))
    }
}

impl Service {
    async fn execute_inner(
        &self,
        request: Request<pb::ExecuteRequest>,
    ) -> std::result::Result<Response<pb::ExecuteResponse>, Status> {
        let identity = self.authenticate(&request)?;
        self.ensure_serving()?;
        let message = request.into_inner();
        let parameters = decode_parameters(message.parameters)?;
        let Outcome {
            query_id,
            result,
            elapsed,
        } = self
            .run(
                &identity,
                &message.sql,
                parameters,
                message.query_id,
                &message.database,
            )
            .await?;
        let response = pb::ExecuteResponse {
            query_id,
            columns: columns_to_proto(&result),
            rows: rows_to_proto(&result.rows),
            affected: result.affected,
            message: result.message.unwrap_or_default(),
            elapsed_micros: micros(elapsed),
        };
        self.check_response_size(prost::Message::encoded_len(&response))?;
        Ok(Response::new(response))
    }

    async fn query_inner(
        &self,
        request: Request<pb::QueryRequest>,
    ) -> std::result::Result<Response<pb::QueryResponse>, Status> {
        let identity = self.authenticate(&request)?;
        self.ensure_serving()?;
        let message = request.into_inner();
        let ceiling = self.context.configuration.read().grpc_max_rows;
        let requested = if message.max_rows == 0 {
            ceiling
        } else {
            usize::try_from(message.max_rows)
                .unwrap_or(ceiling)
                .min(ceiling)
        };
        let parameters = decode_parameters(message.parameters)?;
        let Outcome {
            query_id,
            result,
            elapsed,
        } = self
            .run(
                &identity,
                &message.sql,
                parameters,
                message.query_id,
                &message.database,
            )
            .await?;
        let truncated = result.rows.len() > requested;
        let returned = requested.min(result.rows.len());
        let response = pb::QueryResponse {
            query_id,
            columns: columns_to_proto(&result),
            rows: rows_to_proto(&result.rows[..returned]),
            truncated,
            elapsed_micros: micros(elapsed),
        };
        self.check_response_size(prost::Message::encoded_len(&response))?;
        Ok(Response::new(response))
    }

    async fn catalog_inner(
        &self,
        request: Request<pb::CatalogRequest>,
    ) -> std::result::Result<Response<pb::CatalogResponse>, Status> {
        let identity = self.authenticate(&request)?;
        self.ensure_serving()?;
        let requested = request.into_inner().database;
        let database_name = if requested.is_empty() {
            self.context.databases.default_name().to_owned()
        } else {
            requested
        };
        let Some(database) = self.context.databases.database_for(&database_name) else {
            return Err(error_status(
                tonic::Code::NotFound,
                "database_not_found",
                format!("database `{database_name}` does not exist"),
                None,
            ));
        };
        let session = identity.session().with_database_name(&database_name);
        // Reading the catalog may wait for a replication barrier, so it runs
        // off the async workers.
        let document = tokio::task::spawn_blocking(move || {
            crate::http::catalog_document(&database, &session).and_then(|document| {
                serde_json::to_string(&document).map_err(|error| {
                    SpydError::Internal(format!("the catalog cannot be encoded: {error}"))
                })
            })
        })
        .await
        .map_err(|error| {
            tracing::error!(%error, "a gRPC catalog worker failed");
            error_status(
                tonic::Code::Internal,
                "internal_error",
                "the catalog could not be read",
                None,
            )
        })?
        .map_err(|error| statement_status(&error, 0))?;
        let response = pb::CatalogResponse { document };
        self.check_response_size(prost::Message::encoded_len(&response))?;
        Ok(Response::new(response))
    }

    async fn cancel_inner(
        &self,
        request: Request<pb::CancelRequest>,
    ) -> std::result::Result<Response<pb::CancelResponse>, Status> {
        let identity = self.authenticate(&request)?;
        let query_id = request.into_inner().query_id;
        let entry = self
            .context
            .cancellations
            .lock()
            .get(&query_id)
            .map(|running| (running.tenant, running.user.clone(), running.token.clone()));
        match entry {
            Some((tenant, user, token)) if tenant == identity.tenant && user == identity.user => {
                token.cancel();
                Ok(Response::new(pb::CancelResponse {
                    query_id,
                    cancelled: true,
                }))
            }
            _ => Err(error_status(
                tonic::Code::NotFound,
                "not_found",
                "no running query has that identifier",
                Some(query_id),
            )),
        }
    }
}

/// The bearer token in an `authorization` metadata value.
fn bearer(header: &str) -> Option<&str> {
    let (scheme, token) = header.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("bearer") {
        return None;
    }
    let token = token.trim();
    (!token.is_empty()).then_some(token)
}

fn micros(elapsed: Duration) -> u64 {
    elapsed.as_micros().min(u128::from(u64::MAX)) as u64
}

fn decode_parameters(parameters: Vec<pb::Value>) -> std::result::Result<Vec<EngineValue>, Status> {
    parameters.into_iter().map(value_from_proto).collect()
}

fn columns_to_proto(result: &QueryResult) -> Vec<pb::Column> {
    result
        .columns
        .iter()
        .map(|column| pb::Column {
            name: column.name.clone(),
            data_type: format!("{:?}", column.data_type),
        })
        .collect()
}

fn rows_to_proto(rows: &[Vec<EngineValue>]) -> Vec<pb::Row> {
    rows.iter()
        .map(|row| pb::Row {
            values: row.iter().map(value_to_proto).collect(),
        })
        .collect()
}

/// Map an engine value to its typed protobuf form.
///
/// Every engine variant has an arm, so a value never becomes a silent null.
/// The variants with no protobuf analogue (network addresses, bit strings,
/// XML, ranges, and composites) keep their canonical text or structure, and
/// the column descriptor still carries the engine's type name.
fn value_to_proto(value: &EngineValue) -> pb::Value {
    use pb::value::Kind;
    let kind = match value {
        EngineValue::Null => Kind::NullValue(pb::NullValue::NullValue as i32),
        EngineValue::Bool(value) => Kind::BoolValue(*value),
        EngineValue::U8(value) => Kind::UintValue(u64::from(*value)),
        EngineValue::U16(value) => Kind::UintValue(u64::from(*value)),
        EngineValue::U32(value) => Kind::UintValue(u64::from(*value)),
        EngineValue::U64(value) => Kind::UintValue(*value),
        EngineValue::I8(value) => Kind::IntValue(i64::from(*value)),
        EngineValue::I16(value) => Kind::IntValue(i64::from(*value)),
        EngineValue::I32(value) => Kind::IntValue(i64::from(*value)),
        EngineValue::I64(value) => Kind::IntValue(*value),
        EngineValue::F32(value) => Kind::FloatValue(*value),
        EngineValue::F64(value) => Kind::DoubleValue(*value),
        EngineValue::Decimal { mantissa, scale } => Kind::DecimalValue(pb::DecimalValue {
            mantissa: mantissa.to_le_bytes().to_vec(),
            scale: u32::from(*scale),
        }),
        EngineValue::String(value) => Kind::StringValue(value.to_string()),
        EngineValue::Text(value) => Kind::TextValue(value.to_string()),
        EngineValue::Bytes(value) => Kind::BytesValue(value.to_vec()),
        EngineValue::Timestamp(value) => Kind::TimestampValue(*value),
        EngineValue::Date(value) => Kind::DateValue(*value),
        EngineValue::Uuid(value) => Kind::UuidValue(value.to_vec()),
        EngineValue::Json(value) => Kind::JsonValue(value.to_string()),
        EngineValue::Vector(values) => Kind::VectorValue(pb::VectorValue {
            values: values.to_vec(),
        }),
        EngineValue::GeoPoint { lat, lng } => Kind::GeoPointValue(pb::GeoPoint {
            lat: *lat,
            lng: *lng,
        }),
        EngineValue::Enum(value) => Kind::EnumValue(u32::from(*value)),
        EngineValue::Inet(value) => Kind::InetValue(value.to_string()),
        EngineValue::Cidr(value) => Kind::CidrValue(value.to_string()),
        EngineValue::Macaddr(value) => Kind::MacaddrValue(value.to_string()),
        EngineValue::Bit(value) => Kind::BitValue(value.to_string()),
        EngineValue::Xml(value) => Kind::XmlValue(value.to_string()),
        EngineValue::Range(value) => Kind::RangeValue(value.to_string()),
        EngineValue::Array(values) => Kind::ArrayValue(pb::ArrayValue {
            values: values.iter().map(value_to_proto).collect(),
        }),
        EngineValue::Composite(value) => Kind::CompositeValue(pb::CompositeValue {
            name: value.name.to_string(),
            fields: value
                .fields
                .iter()
                .map(|(name, value)| pb::CompositeField {
                    name: name.to_string(),
                    value: Some(value_to_proto(value)),
                })
                .collect(),
        }),
    };
    pb::Value { kind: Some(kind) }
}

/// Map a typed protobuf value to the engine's representation.
fn value_from_proto(value: pb::Value) -> std::result::Result<EngineValue, Status> {
    use pb::value::Kind;
    let Some(kind) = value.kind else {
        return Ok(EngineValue::Null);
    };
    Ok(match kind {
        Kind::NullValue(_) => EngineValue::Null,
        Kind::BoolValue(value) => EngineValue::Bool(value),
        Kind::IntValue(value) => EngineValue::I64(value),
        Kind::UintValue(value) => EngineValue::U64(value),
        Kind::FloatValue(value) => EngineValue::F32(value),
        Kind::DoubleValue(value) => EngineValue::F64(value),
        Kind::DecimalValue(value) => {
            let mantissa: [u8; 16] = value.mantissa.as_slice().try_into().map_err(|_| {
                Status::invalid_argument("a decimal mantissa must be exactly 16 bytes")
            })?;
            let scale = u8::try_from(value.scale)
                .map_err(|_| Status::invalid_argument("a decimal scale must fit in a byte"))?;
            EngineValue::Decimal {
                mantissa: i128::from_le_bytes(mantissa),
                scale,
            }
        }
        Kind::StringValue(value) => EngineValue::String(value.into()),
        Kind::TextValue(value) => EngineValue::Text(value.into()),
        Kind::BytesValue(value) => EngineValue::Bytes(value.into()),
        Kind::TimestampValue(value) => EngineValue::Timestamp(value),
        Kind::DateValue(value) => EngineValue::Date(value),
        Kind::UuidValue(value) => {
            let bytes: [u8; 16] = value
                .as_slice()
                .try_into()
                .map_err(|_| Status::invalid_argument("a UUID must be exactly 16 bytes"))?;
            EngineValue::Uuid(bytes)
        }
        Kind::JsonValue(value) => {
            EngineValue::Json(serde_json::from_str(&value).map_err(|error| {
                Status::invalid_argument(format!("a JSON parameter is not JSON: {error}"))
            })?)
        }
        Kind::VectorValue(value) => EngineValue::Vector(value.values.into()),
        Kind::GeoPointValue(value) => EngineValue::GeoPoint {
            lat: value.lat,
            lng: value.lng,
        },
        Kind::EnumValue(value) => EngineValue::Enum(
            u16::try_from(value)
                .map_err(|_| Status::invalid_argument("an enumeration index exceeds u16"))?,
        ),
        Kind::InetValue(value) => {
            EngineValue::Inet(Inet::parse(&value).ok_or_else(|| {
                Status::invalid_argument(format!("`{value}` is not an inet value"))
            })?)
        }
        Kind::CidrValue(value) => {
            EngineValue::Cidr(Cidr::parse(&value).ok_or_else(|| {
                Status::invalid_argument(format!("`{value}` is not a cidr value"))
            })?)
        }
        Kind::MacaddrValue(value) => {
            EngineValue::Macaddr(Macaddr::parse(&value).ok_or_else(|| {
                Status::invalid_argument(format!("`{value}` is not a macaddr value"))
            })?)
        }
        Kind::BitValue(value) => {
            EngineValue::Bit(BitString::parse(&value).ok_or_else(|| {
                Status::invalid_argument(format!("`{value}` is not a bit string"))
            })?)
        }
        Kind::XmlValue(value) => {
            EngineValue::Xml(Xml::parse(&value).map_err(|error| {
                Status::invalid_argument(format!("the XML is invalid: {error}"))
            })?)
        }
        Kind::RangeValue(_) => {
            return Err(Status::invalid_argument(
                "a range parameter needs a column type; pass the range as text and cast it",
            ));
        }
        Kind::ArrayValue(value) => EngineValue::Array(
            value
                .values
                .into_iter()
                .map(value_from_proto)
                .collect::<std::result::Result<Vec<_>, Status>>()?
                .into(),
        ),
        Kind::CompositeValue(value) => {
            let fields = value
                .fields
                .into_iter()
                .map(|field| {
                    let field_value = match field.value {
                        Some(field_value) => value_from_proto(field_value)?,
                        None => EngineValue::Null,
                    };
                    Ok((Arc::<str>::from(field.name), field_value))
                })
                .collect::<std::result::Result<Vec<_>, Status>>()?;
            EngineValue::Composite(Arc::new(CompositeValue {
                name: value.name.into(),
                fields,
            }))
        }
    })
}

/// The status for a failed statement, mirroring the HTTP API's classification.
fn statement_status(error: &SpydError, query_id: u64) -> Status {
    let (code, name) = classify(error);
    if code == tonic::Code::Internal {
        tracing::error!(error = %error, "a gRPC statement failed");
        return error_status(code, name, "the statement failed", Some(query_id));
    }
    error_status(
        code,
        name,
        bounded_error(&error.to_string()),
        Some(query_id),
    )
}

fn classify(error: &SpydError) -> (tonic::Code, &'static str) {
    match error {
        SpydError::Replication {
            outcome_unknown, ..
        } => (
            tonic::Code::Unavailable,
            if *outcome_unknown {
                "commit_outcome_unknown"
            } else {
                "replication_unavailable"
            },
        ),
        SpydError::Security(SecurityError::AuthenticationFailed(_)) => {
            (tonic::Code::Unauthenticated, "authentication_failed")
        }
        SpydError::Security(
            SecurityError::PermissionDenied { .. }
            | SecurityError::RlsPolicyDenied { .. }
            | SecurityError::TenantBoundaryViolation { .. },
        ) => (tonic::Code::PermissionDenied, "permission_denied"),
        SpydError::Security(_) => (tonic::Code::Internal, "internal_error"),
        SpydError::Query(QueryError::PermissionDenied(_)) => {
            (tonic::Code::PermissionDenied, "permission_denied")
        }
        SpydError::Query(QueryError::Cancelled) => (tonic::Code::Cancelled, "cancelled"),
        SpydError::Query(QueryError::ResourceBudgetExceeded(_)) => {
            (tonic::Code::ResourceExhausted, "resource_limited")
        }
        SpydError::Query(QueryError::SerializationConflict(_)) => {
            (tonic::Code::Aborted, "serialization_conflict")
        }
        SpydError::Query(QueryError::PreparedStatementExpired) => {
            (tonic::Code::FailedPrecondition, "statement_expired")
        }
        SpydError::Query(_) => (tonic::Code::InvalidArgument, "query_error"),
        SpydError::Transaction(_) => (tonic::Code::Aborted, "transaction_conflict"),
        SpydError::Schema(_) => (tonic::Code::InvalidArgument, "schema_error"),
        SpydError::Config(ConfigError::InsecureProduction(_)) => {
            (tonic::Code::Internal, "internal_error")
        }
        SpydError::Config(_) => (tonic::Code::InvalidArgument, "invalid_configuration"),
        SpydError::InvalidArgument(_) => (tonic::Code::InvalidArgument, "invalid_argument"),
        SpydError::Storage(StorageError::StoreIsReadOnly) => {
            (tonic::Code::FailedPrecondition, "read_only")
        }
        SpydError::Storage(StorageError::OutOfDiskSpace { .. }) => {
            (tonic::Code::ResourceExhausted, "insufficient_storage")
        }
        SpydError::Storage(StorageError::StoreLocked(_)) => {
            (tonic::Code::Unavailable, "store_locked")
        }
        SpydError::Corruption(_)
        | SpydError::Internal(_)
        | SpydError::Io(_)
        | SpydError::Storage(_) => (tonic::Code::Internal, "internal_error"),
    }
}

/// Build a status that carries the machine-readable error code and, when one
/// exists, the query identifier.
fn error_status(
    code: tonic::Code,
    name: &'static str,
    message: impl Into<String>,
    query_id: Option<u64>,
) -> Status {
    let mut metadata = tonic::metadata::MetadataMap::new();
    metadata.insert("spyd-error-code", MetadataValue::from_static(name));
    if let Some(query_id) = query_id
        && let Ok(value) = MetadataValue::try_from(query_id.to_string())
    {
        metadata.insert("spyd-query-id", value);
    }
    let mut status = Status::new(code, message.into());
    *status.metadata_mut() = metadata;
    status
}

#[cfg(test)]
mod tests {
    #[test]
    fn replication_errors_distinguish_uncertain_commit_outcomes() {
        for unknown in [false, true] {
            let error = spyd_core::SpydError::Replication {
                message: "unavailable".to_owned(),
                outcome_unknown: unknown,
            };
            let (status, code) = super::classify(&error);
            assert_eq!(status, tonic::Code::Unavailable);
            assert_eq!(
                code,
                if unknown {
                    "commit_outcome_unknown"
                } else {
                    "replication_unavailable"
                }
            );
        }
    }

    use super::*;

    fn round_trip(value: EngineValue) -> EngineValue {
        value_from_proto(value_to_proto(&value)).expect("the value converts back")
    }

    #[test]
    fn every_supported_value_round_trips_through_its_typed_form() {
        let values = vec![
            EngineValue::Null,
            EngineValue::Bool(true),
            EngineValue::I64(-7),
            EngineValue::U64(u64::MAX),
            EngineValue::F32(-2.25),
            EngineValue::F64(1.5),
            EngineValue::Decimal {
                mantissa: -12_345,
                scale: 3,
            },
            EngineValue::String(Arc::from("bounded")),
            EngineValue::Text(Arc::from("unbounded")),
            EngineValue::Bytes(Arc::from(&b"raw bytes"[..])),
            EngineValue::Timestamp(1_700_000_000_000_000),
            EngineValue::Date(-12),
            EngineValue::Uuid([7; 16]),
            EngineValue::Json(serde_json::json!({"a": [1, 2]})),
            EngineValue::Vector(Arc::from(vec![0.5_f32, 1.5])),
            EngineValue::GeoPoint {
                lat: 51.5,
                lng: -0.12,
            },
            EngineValue::Enum(3),
            EngineValue::Inet(Inet::parse("192.168.0.1/24").expect("an address")),
            EngineValue::Cidr(Cidr::parse("10.0.0.0/8").expect("a network")),
            EngineValue::Macaddr(Macaddr::parse("08:00:2b:01:02:03").expect("a MAC address")),
            EngineValue::Bit(BitString::parse("1010").expect("bits")),
            EngineValue::Xml(Xml::parse("<a/>").expect("XML")),
            EngineValue::Array(Arc::from(vec![EngineValue::I64(1), EngineValue::Null])),
            EngineValue::Composite(Arc::new(CompositeValue {
                name: Arc::from("point"),
                fields: vec![
                    // A protobuf integer is 64-bit; the column descriptor
                    // carries the narrower width, so parameters arrive as I64.
                    (Arc::from("x"), EngineValue::I64(1)),
                    (Arc::from("y"), EngineValue::Null),
                ],
            })),
        ];
        for value in values {
            assert_eq!(round_trip(value.clone()), value, "{value:?}");
        }
    }

    #[test]
    fn a_value_without_a_kind_decodes_as_null() {
        assert_eq!(
            value_from_proto(pb::Value { kind: None }).unwrap(),
            EngineValue::Null
        );
    }

    #[test]
    fn a_malformed_typed_value_is_refused() {
        let cases = [
            pb::Value {
                kind: Some(pb::value::Kind::DecimalValue(pb::DecimalValue {
                    mantissa: vec![0; 8],
                    scale: 2,
                })),
            },
            pb::Value {
                kind: Some(pb::value::Kind::UuidValue(vec![0; 4])),
            },
            pb::Value {
                kind: Some(pb::value::Kind::JsonValue("not json".to_owned())),
            },
            pb::Value {
                kind: Some(pb::value::Kind::RangeValue("(1,2)".to_owned())),
            },
        ];
        for value in cases {
            assert_eq!(
                value_from_proto(value).unwrap_err().code(),
                tonic::Code::InvalidArgument
            );
        }
    }

    #[test]
    fn a_bearer_token_is_parsed_strictly() {
        assert_eq!(bearer("Bearer secret"), Some("secret"));
        assert_eq!(bearer("bearer  secret "), Some("secret"));
        assert_eq!(bearer("Basic secret"), None);
        assert_eq!(bearer("Bearer "), None);
        assert_eq!(bearer("Bearer"), None);
    }

    #[test]
    fn engine_failures_map_to_grpc_codes() {
        let cases = [
            (
                SpydError::Query(QueryError::Cancelled),
                tonic::Code::Cancelled,
            ),
            (
                SpydError::Query(QueryError::PermissionDenied("no".to_owned())),
                tonic::Code::PermissionDenied,
            ),
            (
                SpydError::Query(QueryError::ResourceBudgetExceeded("budget".to_owned())),
                tonic::Code::ResourceExhausted,
            ),
            (
                SpydError::Query(QueryError::PreparedStatementExpired),
                tonic::Code::FailedPrecondition,
            ),
            (
                SpydError::InvalidArgument("bad".to_owned()),
                tonic::Code::InvalidArgument,
            ),
            (
                SpydError::Storage(StorageError::StoreIsReadOnly),
                tonic::Code::FailedPrecondition,
            ),
            (
                SpydError::Storage(StorageError::OutOfDiskSpace {
                    message: "full".to_owned(),
                }),
                tonic::Code::ResourceExhausted,
            ),
            (
                SpydError::Storage(StorageError::StoreLocked("held".to_owned())),
                tonic::Code::Unavailable,
            ),
            (
                SpydError::Internal("boom".to_owned()),
                tonic::Code::Internal,
            ),
        ];
        for (error, expected) in cases {
            assert_eq!(classify(&error).0, expected, "{error}");
        }
    }

    #[test]
    fn an_error_status_carries_the_code_and_query_identifier() {
        let status = error_status(
            tonic::Code::PermissionDenied,
            "permission_denied",
            "no",
            Some(42),
        );
        assert_eq!(status.code(), tonic::Code::PermissionDenied);
        assert_eq!(
            status
                .metadata()
                .get("spyd-error-code")
                .and_then(|value| value.to_str().ok()),
            Some("permission_denied")
        );
        assert_eq!(
            status
                .metadata()
                .get("spyd-query-id")
                .and_then(|value| value.to_str().ok()),
            Some("42")
        );
    }
}
