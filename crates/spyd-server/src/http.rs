//! Authenticated HTTP/1.1 query API.
//!
//! `POST /v1/query` runs one SpydQL statement and returns the same tagged
//! JSON values as SpydWire. `GET /v1/health` is the only unauthenticated
//! route, because a load balancer needs it and it exposes nothing beyond
//! liveness and readiness. Every other request needs a bearer token and is
//! subject to the same credentials, tenant quotas, cancellation registry, and
//! engine audit path as the TCP listener.
//!
//! The parser is deliberately strict: bounded header and body sizes, CRLF
//! only, no `Transfer-Encoding`, no duplicate framing headers, and no
//! request-line ambiguity. A request that breaks a framing rule is rejected
//! before any of it reaches the engine.

use std::collections::hash_map::RandomState;
use std::collections::{BTreeMap, HashMap};
use std::hash::{BuildHasher, Hasher};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{IpAddr, SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use parking_lot::{Mutex, RwLock};
use rustls::ServerConnection;
use serde::{Deserialize, Serialize};
use spyd_core::error::{ConfigError, QueryError, SecurityError, StorageError};
use spyd_core::types::datum::Value;
use spyd_core::{SpydError, SpydResult as Result};
use spyd_query::security::Session;
use spyd_query::{CancellationToken, Database, PreparedStatement};

use crate::metrics::Metrics;
use crate::{
    ActiveGuard, AuthFailureLimiter, ClientIdentity, Databases, ServerConfig, TenantUsageMap,
    WorkloadUsageMap, acquire_tenant_query, acquire_workload_query, authenticate,
    authenticate_password, bounded_error, workload_of,
};

const MAX_HEADER_BYTES: usize = 16 * 1024;
const MAX_HEADERS: usize = 100;
const MAX_REQUEST_LINE_BYTES: usize = 8 * 1024;
const MAX_REQUESTS_PER_CONNECTION: usize = 65_536;
const MAX_REQUEST_ID_BYTES: usize = 64;
const MAX_STATEMENT_BYTES: usize = 1024 * 1024;
const MAX_BODY_BYTES: usize = 64 * 1024 * 1024;
const MAX_RESPONSE_BYTES: usize = 256 * 1024 * 1024;

/// The cancellation registry the HTTP listener shares with the gRPC listener,
/// so a query identifier is unique across both surfaces.
pub(crate) use crate::{QueryCancellations as HttpCancellations, RunningQuery};

/// The open sockets of the HTTP listener, so a drain can close idle ones.
pub(crate) type HttpConnections = Arc<Mutex<HashMap<u64, ConnectionState>>>;

/// One accepted socket and whether it is serving a request.
pub(crate) struct ConnectionState {
    socket: TcpStream,
    busy: Arc<AtomicBool>,
}

/// Removes a connection from the registry even if its thread unwinds.
struct ConnectionRegistration {
    connections: HttpConnections,
    connection_id: u64,
}

impl Drop for ConnectionRegistration {
    fn drop(&mut self) {
        self.connections.lock().remove(&self.connection_id);
    }
}

/// State shared by every HTTP connection.
pub(crate) struct HttpContext {
    pub(crate) database: Arc<Database>,
    pub(crate) databases: Arc<Databases>,
    pub(crate) configuration: Arc<RwLock<ServerConfig>>,
    pub(crate) draining: Arc<AtomicBool>,
    pub(crate) active: Arc<AtomicUsize>,
    pub(crate) metrics: Arc<Metrics>,
    pub(crate) otlp: Option<Arc<crate::otlp::OtlpExporter>>,
    pub(crate) otlp_sampler: Arc<crate::otlp_ingest::TailSampler>,
    pub(crate) cluster_lock: Arc<Mutex<()>>,
    pub(crate) alert_lock: Arc<Mutex<()>>,
    pub(crate) tenant_usage: Arc<Mutex<TenantUsageMap>>,
    pub(crate) workload_usage: Arc<Mutex<WorkloadUsageMap>>,
    pub(crate) auth_limiter: Arc<Mutex<AuthFailureLimiter>>,
    pub(crate) allowlist: Arc<crate::NetworkAllowlist>,
    pub(crate) identity: crate::Identity,
    pub(crate) cancellations: HttpCancellations,
    pub(crate) connections: HttpConnections,
    pub(crate) prepared: Arc<Mutex<PreparedCache>>,
    /// Shared with the gRPC listener, so no two statements share an
    /// identifier.
    pub(crate) next_query: Arc<AtomicU64>,
    pub(crate) next_request: AtomicU64,
    pub(crate) next_connection: AtomicU64,
    /// The bounded pool every statement runs through, shared with the other
    /// listeners because they are the same work on the same cores.
    pub(crate) pool: Arc<spyd_query::pool::StatementPool>,
    pub(crate) replication_mgr: Arc<crate::replication_api::ReplicationManager>,
    pub(crate) cluster_runtime: Arc<crate::cluster::ClusterRuntimeState>,
    /// Opt-in sharing of roles and policies with other nodes and clusters.
    pub(crate) security_sync: Arc<crate::security_sync::SecuritySync>,
    /// Open server-sent event streams, served off the HTTP workers.
    pub(crate) streams: Arc<crate::stream_hub::StreamHub>,
    /// The live view of every linked cluster.
    pub(crate) fleet: Arc<crate::fleet::FleetHub>,
}

/// Bind and start the HTTP listener.
pub(crate) fn start(
    bind: &str,
    tls: Option<Arc<rustls::ServerConfig>>,
    context: HttpContext,
    maximum_connections: usize,
) -> Result<(SocketAddr, JoinHandle<()>)> {
    let address = bind
        .to_socket_addrs()
        .map_err(|error| {
            SpydError::InvalidArgument(format!("the HTTP bind address is invalid: {error}"))
        })?
        .next()
        .ok_or_else(|| {
            SpydError::InvalidArgument("the HTTP bind address resolves to nothing".to_owned())
        })?;
    {
        let configuration = context.configuration.read();
        if configuration.http_max_body_bytes == 0 {
            return Err(SpydError::InvalidArgument(
                "http_max_body_bytes must be positive".to_owned(),
            ));
        }
        if configuration.http_max_response_bytes == 0 {
            return Err(SpydError::InvalidArgument(
                "http_max_response_bytes must be positive".to_owned(),
            ));
        }
        if configuration.http_request_timeout.is_zero() {
            return Err(SpydError::InvalidArgument(
                "http_request_timeout must be positive".to_owned(),
            ));
        }
    }
    if !address.ip().is_loopback() && tls.is_none() {
        return Err(SpydError::InvalidArgument(
            "plaintext HTTP is only allowed on a loopback address".to_owned(),
        ));
    }
    let listener = TcpListener::bind(address).map_err(|error| {
        SpydError::InvalidArgument(format!("the HTTP listener cannot bind: {error}"))
    })?;
    listener.set_nonblocking(true).map_err(SpydError::Io)?;
    let address = listener.local_addr().map_err(SpydError::Io)?;
    let context = Arc::new(context);
    let thread = thread::Builder::new()
        .name("spydhttp-accept".to_owned())
        .spawn(move || accept_loop(listener, context, maximum_connections, tls))
        .map_err(|error| SpydError::Internal(format!("the HTTP acceptor cannot start: {error}")))?;
    Ok((address, thread))
}

fn accept_loop(
    listener: TcpListener,
    context: Arc<HttpContext>,
    maximum_connections: usize,
    tls: Option<Arc<rustls::ServerConfig>>,
) {
    while !context.draining.load(Ordering::Acquire) {
        match listener.accept() {
            Ok((stream, peer)) => {
                if !context.allowlist.allows(peer.ip()) {
                    let _ = stream.shutdown(std::net::Shutdown::Both);
                    continue;
                }
                if context.active.load(Ordering::Acquire) >= maximum_connections {
                    let _ = stream.shutdown(std::net::Shutdown::Both);
                    continue;
                }
                let context = Arc::clone(&context);
                let tls = tls.clone();
                let connection_id = context.next_connection.fetch_add(1, Ordering::Relaxed);
                let busy = Arc::new(AtomicBool::new(false));
                if let Ok(socket) = stream.try_clone() {
                    context.connections.lock().insert(
                        connection_id,
                        ConnectionState {
                            socket,
                            busy: Arc::clone(&busy),
                        },
                    );
                }
                let registration = ConnectionRegistration {
                    connections: Arc::clone(&context.connections),
                    connection_id,
                };
                let _ = thread::Builder::new()
                    .name("spydhttp-connection".to_owned())
                    .spawn(move || {
                        let _registration = registration;
                        let _guard = ActiveGuard::new(&context.active, &context.metrics);
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_nodelay(true);
                        let _ = stream.set_read_timeout(Some(Duration::from_millis(250)));
                        let _ = stream.set_write_timeout(Some(Duration::from_millis(250)));
                        serve(stream, peer.ip(), tls, &context, &busy);
                    });
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(2));
            }
            Err(_) => break,
        }
    }
}

/// Close every idle HTTP connection. Called when the server drains, so an
/// idle keep-alive connection cannot hold the shutdown, while a connection
/// that is serving a request is left to finish it.
pub(crate) fn close_idle_connections(connections: &HttpConnections) {
    for state in connections.lock().values() {
        if !state.busy.load(Ordering::Acquire) {
            let _ = state.socket.shutdown(std::net::Shutdown::Both);
        }
    }
}

/// Ask every running HTTP statement to stop. Called by `shutdown`, after the
/// graceful drain window, so a runaway query cannot hold the process open.
pub(crate) fn cancel_all(cancellations: &HttpCancellations) {
    for running in cancellations.lock().values() {
        running.token.cancel();
    }
}

fn serve(
    stream: TcpStream,
    peer: IpAddr,
    tls: Option<Arc<rustls::ServerConfig>>,
    context: &HttpContext,
    busy: &Arc<AtomicBool>,
) {
    match tls {
        Some(tls) => {
            let Ok(connection) = ServerConnection::new(tls) else {
                return;
            };
            let stream = rustls::StreamOwned::new(connection, stream);
            let (mut stream, buffered, upgrade) = serve_connection(stream, peer, context, busy, true);
            match upgrade {
                Some(Upgrade::Stream(kind, permit)) => {
                    let _ = stream.sock.set_write_timeout(Some(STREAM_WRITE_TIMEOUT));
                    context.streams.adopt_reserved(kind, Box::new(stream), permit);
                }
                Some(Upgrade::Publisher(name, generation)) => {
                    context.fleet.spawn_inbound_reader(
                        name,
                        generation,
                        crate::fleet_publish::InboundStream::Tls(Box::new(stream)),
                        buffered,
                    );
                }
                None => {
                    stream.conn.send_close_notify();
                    let _ = stream.flush();
                }
            }
        }
        None => {
            let (stream, buffered, upgrade) = serve_connection(stream, peer, context, busy, false);
            match upgrade {
                Some(Upgrade::Stream(kind, permit)) => {
                    let _ = stream.set_write_timeout(Some(STREAM_WRITE_TIMEOUT));
                    context.streams.adopt_reserved(kind, Box::new(stream), permit);
                }
                Some(Upgrade::Publisher(name, generation)) => {
                    context.fleet.spawn_inbound_reader(
                        name,
                        generation,
                        crate::fleet_publish::InboundStream::Plain(stream),
                        buffered,
                    );
                }
                None => {}
            }
        }
    }
}

/// Short write timeout applied to SSE viewer sockets handed to `StreamHub`,
/// so a stalled browser fails fast instead of blocking healthy viewers.
const STREAM_WRITE_TIMEOUT: Duration = Duration::from_millis(50);

/// What a connection becomes after its last response, instead of closing.
#[derive(Debug)]
pub(crate) enum Upgrade {
    /// A server-sent event stream, served by the stream hub, carrying its
    /// reserved capacity slot.
    Stream(crate::stream_hub::StreamKind, crate::stream_hub::StreamPermit),
    /// A cluster publishing its telemetry to this hub: the link name and the
    /// generation the hub accepted it under.
    Publisher(String, u64),
}

/// One request as it was received, before any of it is trusted.
pub(crate) struct HttpRequest {
    pub(crate) method: String,
    pub(crate) path: String,
    /// The raw query string, preserved for the SSO callback and APM filters.
    pub(crate) query: String,
    pub(crate) headers: Vec<(String, String)>,
    pub(crate) body: Vec<u8>,
    pub(crate) keep_alive: bool,
    pub(crate) request_id: Option<String>,
}

impl HttpRequest {
    pub(crate) fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }
}

enum ReadOutcome {
    Request(HttpRequest),
    Reject(HttpResponse),
    Closed,
}

struct Connection<S: Read + Write> {
    reader: BufReader<S>,
}

impl<S: Read + Write> Connection<S> {
    fn new(stream: S) -> Connection<S> {
        Connection {
            reader: BufReader::with_capacity(8 * 1024, stream),
        }
    }

    fn write_bytes(&mut self, bytes: &[u8], deadline: Instant) -> io::Result<()> {
        let writer = self.reader.get_mut();
        write_all_deadline(writer, bytes, deadline)?;
        flush_deadline(writer, deadline)
    }

    fn read_request(
        &mut self,
        context: &HttpContext,
        deadline: Instant,
    ) -> io::Result<ReadOutcome> {
        let line = match read_line(&mut self.reader, MAX_REQUEST_LINE_BYTES, deadline) {
            Ok(Some(line)) => line,
            Ok(None) => return Ok(ReadOutcome::Closed),
            Err(error) if error.kind() == io::ErrorKind::InvalidData => {
                return Ok(ReadOutcome::Reject(reject(
                    400,
                    "malformed_request",
                    "the request line is not valid HTTP",
                )));
            }
            Err(error) => return Err(error),
        };
        if line.is_empty() {
            return Ok(ReadOutcome::Reject(reject(
                400,
                "malformed_request",
                "the request line is empty",
            )));
        }
        let Ok(line) = std::str::from_utf8(&line) else {
            return Ok(ReadOutcome::Reject(reject(
                400,
                "malformed_request",
                "the request line is not valid UTF-8",
            )));
        };
        let mut parts = line.split(' ');
        let method = parts.next().unwrap_or_default();
        let target = parts.next().unwrap_or_default();
        let version = parts.next().unwrap_or_default();
        if parts.next().is_some()
            || method.is_empty()
            || target.is_empty()
            || method.len() > 16
            || !method.bytes().all(|byte| byte.is_ascii_uppercase())
        {
            return Ok(ReadOutcome::Reject(reject(
                400,
                "malformed_request",
                "the request line is not `METHOD target HTTP/1.1`",
            )));
        }
        if version != "HTTP/1.1" && version != "HTTP/1.0" {
            return Ok(ReadOutcome::Reject(reject(
                505,
                "unsupported_version",
                "only HTTP/1.0 and HTTP/1.1 are supported",
            )));
        }
        let (path, query) = match target.split_once('?') {
            Some((path, query)) => (path, query),
            None => (target, ""),
        };
        if query.len() > 4096 {
            return Ok(ReadOutcome::Reject(reject(
                400,
                "malformed_request",
                "the request query is too long",
            )));
        }
        if !path.starts_with('/')
            || path.len() > 2048
            || !path.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
        {
            return Ok(ReadOutcome::Reject(reject(
                400,
                "malformed_request",
                "the request target is not a valid path",
            )));
        }

        let mut headers: Vec<(String, String)> = Vec::new();
        let mut content_length: Option<usize> = None;
        let mut has_host = false;
        let mut expect_continue = false;
        let mut connection_close = false;
        let mut connection_keep_alive = false;
        let mut received = line.len() + 2;
        loop {
            let header = match read_line(&mut self.reader, MAX_HEADER_BYTES, deadline) {
                Ok(Some(header)) => header,
                Ok(None) => {
                    return Ok(ReadOutcome::Reject(reject(
                        400,
                        "malformed_request",
                        "the headers ended before the empty line",
                    )));
                }
                Err(error) if error.kind() == io::ErrorKind::InvalidData => {
                    return Ok(ReadOutcome::Reject(reject(
                        431,
                        "headers_too_large",
                        "a header line is too long",
                    )));
                }
                Err(error) => return Err(error),
            };
            received = received.saturating_add(header.len() + 2);
            if received > MAX_HEADER_BYTES {
                return Ok(ReadOutcome::Reject(reject(
                    431,
                    "headers_too_large",
                    "the request headers exceed the configured bound",
                )));
            }
            if header.is_empty() {
                break;
            }
            if headers.len() >= MAX_HEADERS {
                return Ok(ReadOutcome::Reject(reject(
                    431,
                    "headers_too_large",
                    "the request has too many headers",
                )));
            }
            if header[0] == b' ' || header[0] == b'\t' {
                return Ok(ReadOutcome::Reject(reject(
                    400,
                    "malformed_request",
                    "folded headers are not accepted",
                )));
            }
            let Some(colon) = header.iter().position(|byte| *byte == b':') else {
                return Ok(ReadOutcome::Reject(reject(
                    400,
                    "malformed_request",
                    "a header has no colon",
                )));
            };
            let name = &header[..colon];
            let value = header[colon + 1..].trim_ascii();
            if name.is_empty() || !name.iter().all(|byte| is_token_byte(*byte)) {
                return Ok(ReadOutcome::Reject(reject(
                    400,
                    "malformed_request",
                    "a header name is not a valid token",
                )));
            }
            if value.iter().any(|byte| *byte < 0x20 || *byte == 0x7f) {
                return Ok(ReadOutcome::Reject(reject(
                    400,
                    "malformed_request",
                    "a header value contains a control character",
                )));
            }
            let (Ok(name), Ok(value)) = (std::str::from_utf8(name), std::str::from_utf8(value))
            else {
                return Ok(ReadOutcome::Reject(reject(
                    400,
                    "malformed_request",
                    "a header is not valid UTF-8",
                )));
            };
            if single_valued_header(name)
                && headers
                    .iter()
                    .any(|(existing, _)| existing.eq_ignore_ascii_case(name))
            {
                return Ok(ReadOutcome::Reject(reject(
                    400,
                    "duplicate_header",
                    "a single-valued header may appear once",
                )));
            }

            if name.eq_ignore_ascii_case("content-length") {
                if content_length.is_some() {
                    return Ok(ReadOutcome::Reject(reject(
                        400,
                        "malformed_request",
                        "a request may carry one Content-Length",
                    )));
                }
                match value.parse::<usize>() {
                    Ok(length) if value.bytes().all(|byte| byte.is_ascii_digit()) => {
                        content_length = Some(length)
                    }
                    _ => {
                        return Ok(ReadOutcome::Reject(reject(
                            400,
                            "malformed_request",
                            "Content-Length is not a decimal number",
                        )));
                    }
                }
            } else if name.eq_ignore_ascii_case("transfer-encoding") {
                return Ok(ReadOutcome::Reject(reject(
                    501,
                    "unsupported_transfer_encoding",
                    "Transfer-Encoding is not supported; send Content-Length",
                )));
            } else if name.eq_ignore_ascii_case("host") {
                has_host = true;
            } else if name.eq_ignore_ascii_case("expect") {
                if value.eq_ignore_ascii_case("100-continue") {
                    expect_continue = true;
                } else {
                    return Ok(ReadOutcome::Reject(reject(
                        417,
                        "unsupported_expectation",
                        "only Expect: 100-continue is supported",
                    )));
                }
            } else if name.eq_ignore_ascii_case("connection") {
                for token in value.split(',') {
                    let token = token.trim();
                    if token.eq_ignore_ascii_case("close") {
                        connection_close = true;
                    } else if token.eq_ignore_ascii_case("keep-alive") {
                        connection_keep_alive = true;
                    }
                }
            }
            headers.push((name.to_owned(), value.to_owned()));
        }
        if version == "HTTP/1.1" && !has_host {
            return Ok(ReadOutcome::Reject(reject(
                400,
                "malformed_request",
                "HTTP/1.1 requires a Host header",
            )));
        }
        let length = content_length.unwrap_or(0);
        let maximum = context
            .configuration
            .read()
            .http_max_body_bytes
            .min(MAX_BODY_BYTES);
        if length > maximum {
            return Ok(ReadOutcome::Reject(reject(
                413,
                "body_too_large",
                "the request body exceeds http_max_body_bytes",
            )));
        }
        if length > 0 && matches!(method, "GET" | "HEAD" | "DELETE" | "OPTIONS") {
            return Ok(ReadOutcome::Reject(reject(
                400,
                "malformed_request",
                "this method does not carry a body",
            )));
        }
        if expect_continue && length > 0 {
            self.write_bytes(b"HTTP/1.1 100 Continue\r\n\r\n", deadline)?;
        }
        let body = if length > 0 {
            read_body(&mut self.reader, length, deadline)?
        } else {
            Vec::new()
        };
        context.metrics.bytes_in(received.saturating_add(length));
        let keep_alive = if version == "HTTP/1.0" {
            connection_keep_alive && !connection_close
        } else {
            !connection_close
        };
        let request_id = headers
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case("x-request-id"))
            .map(|(_, value)| value.as_str())
            .filter(|value| valid_request_id(value))
            .map(str::to_owned);
        Ok(ReadOutcome::Request(HttpRequest {
            method: method.to_owned(),
            path: path.to_owned(),
            query: query.to_owned(),
            headers,
            body,
            keep_alive,
            request_id,
        }))
    }

    /// The headers of an event stream: no length, kept open, never cached.
    fn write_stream_head(
        &mut self,
        response: &HttpResponse,
        secure: bool,
        deadline: Instant,
    ) -> io::Result<()> {
        let mut head = String::with_capacity(512);
        head.push_str("HTTP/1.1 200 OK\r\nServer: spyddb\r\nContent-Type: ");
        head.push_str(response.content_type);
        head.push_str("\r\nX-Content-Type-Options: nosniff\r\nReferrer-Policy: no-referrer\r\n");
        head.push_str("Content-Security-Policy: ");
        head.push_str(response.csp);
        head.push_str("\r\nConnection: keep-alive\r\n");
        if secure {
            head.push_str("Strict-Transport-Security: max-age=31536000\r\n");
        }
        if let Some(request_id) = &response.request_id {
            head.push_str("X-Request-Id: ");
            head.push_str(request_id);
            head.push_str("\r\n");
        }
        for (name, value) in &response.headers {
            head.push_str(name);
            head.push_str(": ");
            head.push_str(value);
            head.push_str("\r\n");
        }
        head.push_str("\r\n: open\n\n");
        let writer = self.reader.get_mut();
        write_all_deadline(writer, head.as_bytes(), deadline)?;
        flush_deadline(writer, deadline)
    }

    fn write_response(
        &mut self,
        response: &HttpResponse,
        keep_alive: bool,
        head_only: bool,
        secure: bool,
        metrics: &Metrics,
        deadline: Instant,
    ) -> io::Result<()> {
        let mut head = String::with_capacity(512);
        head.push_str("HTTP/1.1 ");
        head.push_str(&response.status.to_string());
        head.push(' ');
        head.push_str(reason(response.status));
        head.push_str("\r\nServer: spyddb\r\nContent-Type: ");
        head.push_str(response.content_type);
        head.push_str("\r\n");
        // API answers are never cached; a response that states its own policy
        // (the Studio's fingerprinted assets) keeps it.
        if !response
            .headers
            .iter()
            .any(|(name, _)| name.eq_ignore_ascii_case("cache-control"))
        {
            head.push_str("Cache-Control: no-store\r\n");
        }
        head.push_str("X-Content-Type-Options: nosniff\r\n");
        head.push_str("Referrer-Policy: no-referrer\r\n");
        head.push_str("Content-Security-Policy: ");
        head.push_str(response.csp);
        head.push_str("\r\n");
        if secure {
            head.push_str("Strict-Transport-Security: max-age=31536000\r\n");
        }
        head.push_str("Content-Length: ");
        head.push_str(&response.body.len().to_string());
        head.push_str("\r\n");
        head.push_str(if keep_alive {
            "Connection: keep-alive\r\n"
        } else {
            "Connection: close\r\n"
        });
        if let Some(request_id) = &response.request_id {
            head.push_str("X-Request-Id: ");
            head.push_str(request_id);
            head.push_str("\r\n");
        }
        for (name, value) in &response.headers {
            head.push_str(name);
            head.push_str(": ");
            head.push_str(value);
            head.push_str("\r\n");
        }
        head.push_str("\r\n");
        let head = head.into_bytes();
        metrics.bytes_out(head.len().saturating_add(if head_only {
            0
        } else {
            response.body.len()
        }));
        let writer = self.reader.get_mut();
        write_all_deadline(writer, &head, deadline)?;
        if !head_only && !response.body.is_empty() {
            write_all_deadline(writer, &response.body, deadline)?;
        }
        flush_deadline(writer, deadline)
    }
}

fn read_line<R: BufRead>(
    reader: &mut R,
    limit: usize,
    deadline: Instant,
) -> io::Result<Option<Vec<u8>>> {
    let mut raw = Vec::new();
    loop {
        let remaining = limit.saturating_add(2).saturating_sub(raw.len()).max(1);
        match reader
            .by_ref()
            .take(remaining as u64)
            .read_until(b'\n', &mut raw)
        {
            Ok(0) => return Ok(if raw.is_empty() { None } else { Some(raw) }),
            Ok(_) => break,
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) && Instant::now() < deadline => {}
            Err(error) => return Err(error),
        }
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "the request deadline passed",
            ));
        }
    }
    if raw.len() > limit.saturating_add(1) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "a line exceeds its bound",
        ));
    }
    if raw.len() < 2 || raw.last() != Some(&b'\n') || raw[raw.len() - 2] != b'\r' {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "a line must end with CRLF",
        ));
    }
    raw.truncate(raw.len() - 2);
    Ok(Some(raw))
}

fn read_body<R: Read>(reader: &mut R, length: usize, deadline: Instant) -> io::Result<Vec<u8>> {
    let mut body = vec![0u8; length];
    let mut filled = 0usize;
    while filled < length {
        match reader.read(&mut body[filled..]) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "the body ended before its Content-Length",
                ));
            }
            Ok(read) => filled += read,
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) && Instant::now() < deadline => {}
            Err(error) => return Err(error),
        }
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "the request deadline passed",
            ));
        }
    }
    Ok(body)
}

fn write_all_deadline<W: Write>(
    writer: &mut W,
    mut bytes: &[u8],
    deadline: Instant,
) -> io::Result<()> {
    while !bytes.is_empty() {
        match writer.write(bytes) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "the connection accepted no bytes",
                ));
            }
            Ok(written) => bytes = &bytes[written..],
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) && Instant::now() < deadline => {}
            Err(error) => return Err(error),
        }
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "the response deadline passed",
            ));
        }
    }
    Ok(())
}

fn flush_deadline<W: Write>(writer: &mut W, deadline: Instant) -> io::Result<()> {
    loop {
        match writer.flush() {
            Ok(()) => return Ok(()),
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) && Instant::now() < deadline => {}
            Err(error) => return Err(error),
        }
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "the response deadline passed",
            ));
        }
    }
}

/// Serve requests on `stream` until it closes. Returns the stream, any
/// unread bytes buffered after the upgraded request, and the upgrade when the
/// last response opened a stream or publisher connection.
fn serve_connection<S: Read + Write>(
    stream: S,
    peer: IpAddr,
    context: &HttpContext,
    busy: &Arc<AtomicBool>,
    secure: bool,
) -> (S, Vec<u8>, Option<Upgrade>) {
    let mut connection = Connection::new(stream);
    let upgrade = serve_requests(&mut connection, peer, context, busy, secure)
        .ok()
        .flatten();
    let buffered = connection.reader.buffer().to_vec();
    (connection.reader.into_inner(), buffered, upgrade)
}

fn serve_requests<S: Read + Write>(
    connection: &mut Connection<S>,
    peer: IpAddr,
    context: &HttpContext,
    busy: &Arc<AtomicBool>,
    secure: bool,
) -> io::Result<Option<Upgrade>> {
    let mut served = 0usize;
    loop {
        busy.store(false, Ordering::Release);
        if context.draining.load(Ordering::Acquire) {
            return Ok(None);
        }
        let request_timeout = context.configuration.read().http_request_timeout;
        let outcome = match connection.read_request(context, Instant::now() + request_timeout) {
            Ok(outcome) => outcome,
            Err(_) => return Ok(None),
        };
        busy.store(true, Ordering::Release);
        let request = match outcome {
            ReadOutcome::Closed => return Ok(None),
            ReadOutcome::Reject(response) => {
                context.metrics.http_request(true);
                connection.write_response(
                    &response,
                    false,
                    false,
                    secure,
                    &context.metrics,
                    Instant::now() + request_timeout,
                )?;
                return Ok(None);
            }
            ReadOutcome::Request(request) => request,
        };
        let keep_alive = request.keep_alive && served + 1 < MAX_REQUESTS_PER_CONNECTION;
        let mut response = match catch_unwind(AssertUnwindSafe(|| handle(&request, peer, context))) {
            Ok(response) => response,
            Err(_) => {
                tracing::error!(path = %request.path, "the HTTP handler panicked");
                error_response(
                    500,
                    "internal_error",
                    "the request failed",
                    request.request_id.as_deref(),
                    None,
                )
            }
        };
        let head_only = request.method == "HEAD";
        if response.status == 200
            && !head_only
            && let Some(upgrade) = response.stream.take()
        {
            if let Err(error) =
                connection.write_stream_head(&response, secure, Instant::now() + request_timeout)
            {
                if let Upgrade::Publisher(name, generation) = *upgrade {
                    context
                        .fleet
                        .inbound_disconnected(&name, generation, error.to_string());
                }
                return Err(error);
            }
            return Ok(Some(*upgrade));
        }
        connection.write_response(
            &response,
            keep_alive,
            head_only,
            secure,
            &context.metrics,
            Instant::now() + request_timeout,
        )?;
        served += 1;
        if !keep_alive || context.draining.load(Ordering::Acquire) {
            return Ok(None);
        }
    }
}

fn handle(request: &HttpRequest, peer: IpAddr, context: &HttpContext) -> HttpResponse {
    let request_id = request
        .request_id
        .clone()
        .unwrap_or_else(|| next_request_id(context));
    let started = Instant::now();
    let mut response = route(request, peer, context, &request_id);
    response.request_id = Some(request_id.clone());
    response = apply_cors(response, request, context);
    context.metrics.http_request(response.status >= 400);
    if response.status >= 500 {
        tracing::warn!(
            method = %request.method,
            path = %request.path,
            status = response.status,
            elapsed_ms = started.elapsed().as_millis() as u64,
            "http request"
        );
    } else {
        tracing::debug!(
            method = %request.method,
            path = %request.path,
            status = response.status,
            elapsed_ms = started.elapsed().as_millis() as u64,
            "http request"
        );
    }
    response
}

fn route(
    request: &HttpRequest,
    peer: IpAddr,
    context: &HttpContext,
    request_id: &str,
) -> HttpResponse {
    if request.method == "OPTIONS" {
        return preflight(request, context, request_id);
    }
    if request.path == "/v1/health" {
        if request.method != "GET" && request.method != "HEAD" {
            return method_not_allowed("GET, HEAD", request_id);
        }
        return health(context);
    }
    if request.path == "/v1/auth/providers" {
        if request.method != "GET" && request.method != "HEAD" {
            return method_not_allowed("GET, HEAD", request_id);
        }
        return auth_providers(context);
    }
    if request.path == "/v1/auth/login" {
        if request.method != "POST" {
            return method_not_allowed("POST", request_id);
        }
        return password_login(request, peer, context, request_id);
    }
    if let Some(asset) = studio_asset(request, request_id) {
        return asset;
    }
    // Browser SSO is the one route family that authenticates with the IdP
    // rather than a bearer token. It is still rate limited and still fails
    // closed; it simply has no bearer token to check.
    if request.path != "/v1/auth/logout"
        && let Some(rest) = request.path.strip_prefix("/v1/auth/")
    {
        return auth_route(request, rest, peer, context, request_id);
    }
    let identity = match authorized(request, peer, context, request_id) {
        Ok(identity) => identity,
        Err(response) => return response,
    };
    if context.draining.load(Ordering::Acquire) {
        return error_response(
            503,
            "draining",
            "the server is draining",
            Some(request_id),
            None,
        );
    }
    let mut session = identity.session();
    let tenant = identity.tenant;
    // Browsing a linked cluster: forward before choosing a local database,
    // which may not exist here at all.
    if let Some(cluster) = request
        .header(crate::cluster_proxy::CLUSTER_HEADER)
        .filter(|name| !name.is_empty() && *name != "local")
    {
        return crate::cluster_proxy::forward(request, &session, cluster, context, request_id);
    }
    let database_name = request
        .header("x-spyd-database")
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| context.databases.default_name());
    let Some(database) = context.databases.database_for(database_name) else {
        return error_response(
            404,
            "database_not_found",
            &format!("database `{database_name}` does not exist"),
            Some(request_id),
            None,
        );
    };
    session = session.with_database_name(database_name);
    context.security_sync.attach(database_name, &database);
    match (request.method.as_str(), request.path.as_str()) {
        ("POST", "/v1/query") => query(request, &session, tenant, context, &database, request_id),
        ("GET", "/v1/cluster/telemetry") => match require_fleet_reader(&session, request_id) {
            Ok(()) => HttpResponse::json(200, context.fleet_local_summary()),
            Err(response) => response,
        },
        ("GET", "/v1/cluster/telemetry/stream") => open_stream(
            context,
            &session,
            crate::stream_hub::StreamKind::Telemetry,
            request_id,
        ),
        ("GET", "/v1/cluster/fleet") => match require_fleet_reader(&session, request_id) {
            Ok(()) => {
                let params = crate::apm_api::parse_query_map(&request.query);
                let number = |key: &str, default: usize| {
                    params
                        .get(key)
                        .and_then(|value| value.parse::<usize>().ok())
                        .unwrap_or(default)
                };
                HttpResponse::json_value(
                    200,
                    &context
                        .fleet
                        .snapshot_json(number("offset", 0), number("limit", 500).clamp(1, 5000)),
                )
            }
            Err(response) => response,
        },
        ("GET", "/v1/cluster/fleet/publish") => {
            accept_publisher(request, &session, context, &database, request_id)
        }
        ("GET", "/v1/cluster/fleet/stream") => open_stream(
            context,
            &session,
            crate::stream_hub::StreamKind::Fleet,
            request_id,
        ),
        ("GET", "/v1/cluster/security/state") => {
            crate::security_sync::http_state(&session, &database, request_id)
        }
        ("POST", "/v1/cluster/security/apply") => {
            crate::security_sync::http_apply(request, &session, &database, request_id)
        }
        ("GET", "/v1/cluster/security/sync") => crate::security_sync::http_sync_get(
            &context.security_sync,
            database_name,
            &session,
            &database,
            request_id,
        ),
        ("PUT", "/v1/cluster/security/sync") => crate::security_sync::http_sync_put(
            &context.security_sync,
            database_name,
            request,
            &session,
            context,
            &database,
            request_id,
        ),
        ("POST", "/v1/search") => search(request, &session, tenant, context, &database, request_id),
        ("POST", "/v1/suggest") => {
            suggest(request, &session, tenant, context, &database, request_id)
        }
        ("POST", "/v1/prepare") => prepare(request, &session, context, &database, request_id),
        ("POST", "/v1/execute") => {
            execute_prepared(request, &session, tenant, context, &database, request_id)
        }
        ("DELETE", path) if path.starts_with("/v1/prepared/") => {
            close_prepared(path, tenant, &session, context, request_id)
        }
        ("GET", "/v1/catalog") => catalog(&database, &session, request_id),
        ("GET", "/v1/session") => session_info(&session, &database, context),
        ("GET", "/v1/stats") => stats(&session, &database, context, request_id),
        ("POST", "/v1/traces") => {
            crate::apm_api::otlp_traces(request, &session, &database, context, request_id)
        }
        ("POST", "/v1/metrics") => {
            crate::apm_api::otlp_metrics(request, &session, &database, request_id)
        }
        ("POST", "/v1/logs") => crate::apm_api::otlp_logs(request, &session, &database, request_id),
        ("POST", "/v1/profiles") => {
            crate::apm_api::apm_ingest_profile(request, &session, &database, request_id)
        }
        ("POST", "/v1/apm/rum") => {
            crate::apm_api::apm_ingest_rum(request, &session, &database, request_id)
        }
        ("POST", "/v1/apm/bootstrap") => {
            crate::apm_api::apm_bootstrap(&session, &database, request_id)
        }
        ("GET", "/v1/apm/services") => {
            crate::apm_api::apm_services(&session, &database, request_id)
        }
        ("GET", "/v1/apm/timeseries") => {
            crate::apm_api::apm_timeseries(request, &session, &database, request_id)
        }
        ("GET", "/v1/apm/traces") => {
            crate::apm_api::apm_traces(request, &session, &database, request_id)
        }
        ("GET", path) if path.starts_with("/v1/apm/traces/") => crate::apm_api::apm_trace_detail(
            &path["/v1/apm/traces/".len()..],
            &session,
            &database,
            request_id,
        ),
        ("GET", "/v1/apm/service-map") => {
            crate::apm_api::apm_service_map(&session, &database, request_id)
        }
        ("GET", "/v1/apm/errors") => crate::apm_api::apm_errors(&session, &database, request_id),
        ("POST", path) if path.starts_with("/v1/apm/errors/") && path.ends_with("/status") => {
            let mid = &path["/v1/apm/errors/".len()..path.len() - "/status".len()];
            crate::apm_api::apm_update_error_status(mid, request, &session, &database, request_id)
        }
        ("GET", "/v1/apm/profiles") => {
            crate::apm_api::apm_profiles(request, &session, &database, request_id)
        }
        ("GET", "/v1/apm/rum") => crate::apm_api::apm_rum(request, &session, &database, request_id),
        ("GET", "/v1/apm/synthetics") => {
            crate::apm_api::apm_synthetics_list(&session, &database, request_id)
        }
        ("POST", "/v1/apm/synthetics") => {
            crate::apm_api::apm_synthetics_create(request, &session, &database, request_id)
        }
        ("DELETE", path) if path.starts_with("/v1/apm/synthetics/") => {
            crate::apm_api::apm_synthetics_delete(
                &path["/v1/apm/synthetics/".len()..],
                &session,
                &database,
                request_id,
            )
        }
        ("POST", "/v1/apm/synthetics/run") => {
            crate::apm_api::apm_synthetics_run(request, &session, &database, request_id)
        }
        ("GET", "/v1/apm/sampling") => crate::apm_api::apm_sampling_get(context),
        ("PUT", "/v1/apm/sampling") => {
            crate::apm_api::apm_sampling_put(request, &session, &database, context, request_id)
        }
        ("GET", "/v1/cluster/topology") => {
            crate::cluster::cluster_topology(&session, context, &database, request_id)
        }
        ("GET", "/v1/cluster/catalog/sync") => {
            crate::cluster::cluster_catalog_sync(&session, context, &database, request_id)
        }
        ("POST", "/v1/cluster/catalog/replicate") => crate::cluster::cluster_catalog_replicate(
            request, &session, context, &database, request_id,
        ),
        ("POST", "/v1/cluster/nodes") => {
            crate::cluster::cluster_upsert_node(request, &session, context, &database, request_id)
        }
        ("DELETE", path) if path.starts_with("/v1/cluster/nodes/") => {
            crate::cluster::cluster_delete_node(
                &path["/v1/cluster/nodes/".len()..],
                &session,
                context,
                &database,
                request_id,
            )
        }
        ("POST", "/v1/cluster/shards") => {
            crate::cluster::cluster_create_shards(request, &session, context, &database, request_id)
        }
        ("POST", "/v1/cluster/shards/split") => {
            crate::cluster::cluster_split_shard(request, &session, context, &database, request_id)
        }
        ("POST", "/v1/cluster/shards/rebalance") => crate::cluster::cluster_rebalance_shard(
            request, &session, context, &database, request_id,
        ),
        ("POST", "/v1/cluster/insert") => {
            crate::cluster::cluster_insert(request, &session, context, &database, request_id)
        }
        ("POST", "/v1/cluster/query") => {
            crate::cluster::cluster_query(request, &session, context, &database, request_id)
        }
        ("GET", "/v1/cluster/raft/groups") => {
            crate::cluster::cluster_raft_groups_list(&session, context, &database, request_id)
        }
        ("POST", "/v1/cluster/raft/groups") => crate::cluster::cluster_raft_groups_create(
            request, &session, context, &database, request_id,
        ),
        ("POST", "/v1/cluster/tx") => crate::tx_coordinator::cluster_tx_execute(
            request, &session, context, &database, request_id,
        ),
        ("POST", "/v1/cluster/tx/prepare") => {
            crate::tx_coordinator::cluster_tx_prepare(request, &session, &database, request_id)
        }
        ("POST", "/v1/cluster/tx/commit") => {
            crate::tx_coordinator::cluster_tx_commit(request, &session, &database, request_id)
        }
        ("POST", "/v1/cluster/tx/abort") => {
            crate::tx_coordinator::cluster_tx_abort(request, &session, &database, request_id)
        }
        ("POST", "/v1/cluster/tx/forget") => {
            crate::tx_coordinator::cluster_tx_forget(request, &session, &database, request_id)
        }
        ("POST", "/v1/cluster/tx/recover") => crate::tx_coordinator::cluster_tx_recover(
            request, &session, context, &database, request_id,
        ),
        ("GET", path) if path.starts_with("/v1/cluster/schema/") => {
            crate::cluster::cluster_schema_get(
                &path["/v1/cluster/schema/".len()..],
                &session,
                &database,
                request_id,
            )
        }
        ("POST", "/v1/cluster/links") => {
            crate::cluster::cluster_create_link(request, &session, context, &database, request_id)
        }
        ("DELETE", path) if path.starts_with("/v1/cluster/links/") => {
            crate::cluster::cluster_delete_link(
                &path["/v1/cluster/links/".len()..],
                &session,
                context,
                &database,
                request_id,
            )
        }
        ("GET", "/v1/cluster/ccr") => {
            crate::cluster::cluster_ccr_list(&session, context, &database, request_id)
        }
        ("POST", "/v1/cluster/ccr") => {
            crate::cluster::cluster_ccr_create(request, &session, context, &database, request_id)
        }
        ("POST", "/v1/cluster/ccr/sync") => {
            crate::cluster::cluster_ccr_sync(request, &session, context, &database, request_id)
        }
        ("GET", "/v1/cluster/ccr/conflicts") => {
            crate::cluster::cluster_ccr_conflicts(&session, context, &database, request_id)
        }
        ("POST", "/v1/cluster/ccr/feed/ensure") => {
            crate::cluster::cluster_ccr_feed_ensure(request, &session, &database, request_id)
        }
        ("POST", "/v1/cluster/ccr/feed/read") => {
            crate::cluster::cluster_ccr_feed_read(request, &session, &database, request_id)
        }
        ("POST", "/v1/cluster/ccr/feed/ack") => {
            crate::cluster::cluster_ccr_feed_ack(request, &session, &database, request_id)
        }
        ("POST", "/v1/cluster/dr/drill") => {
            crate::cluster::cluster_dr_drill(request, &session, context, &database, request_id)
        }
        ("POST", "/v1/cluster/dr/failover") => {
            crate::cluster::cluster_dr_failover(request, &session, context, &database, request_id)
        }
        ("POST", "/v1/cluster/dr/failback") => {
            crate::cluster::cluster_dr_failback(request, &session, context, &database, request_id)
        }
        ("GET", "/v1/alerts/channels") => {
            crate::alerting::alerts_channels_list(&session, &database, request_id)
        }
        ("POST", "/v1/alerts/channels") => {
            crate::alerting::alerts_channels_create(request, &session, &database, request_id)
        }
        ("POST", path) if path.starts_with("/v1/alerts/channels/") && path.ends_with("/test") => {
            let mid = &path["/v1/alerts/channels/".len()..path.len() - "/test".len()];
            crate::alerting::alerts_channels_test(mid, &session, &database, request_id)
        }
        ("DELETE", path) if path.starts_with("/v1/alerts/channels/") => {
            crate::alerting::alerts_channels_delete(
                &path["/v1/alerts/channels/".len()..],
                &session,
                &database,
                request_id,
            )
        }
        ("GET", "/v1/alerts/rules") => {
            crate::alerting::alerts_rules_list(&session, &database, request_id)
        }
        ("POST", "/v1/alerts/rules") => {
            crate::alerting::alerts_rules_create(request, &session, &database, request_id)
        }
        ("POST", path) if path.starts_with("/v1/alerts/rules/") && path.ends_with("/silence") => {
            let mid = &path["/v1/alerts/rules/".len()..path.len() - "/silence".len()];
            crate::alerting::alerts_rules_silence(mid, request, &session, &database, request_id)
        }
        ("DELETE", path) if path.starts_with("/v1/alerts/rules/") => {
            crate::alerting::alerts_rules_delete(
                &path["/v1/alerts/rules/".len()..],
                &session,
                &database,
                request_id,
            )
        }
        ("POST", "/v1/alerts/evaluate") => {
            crate::alerting::alerts_evaluate(&session, context, &database, request_id)
        }
        ("GET", "/v1/alerts/events") => {
            crate::alerting::alerts_events_list(&session, &database, request_id)
        }
        ("GET", "/v1/slos") => crate::alerting::slos_list(&session, &database, request_id),
        ("POST", "/v1/slos") => {
            crate::alerting::slos_create(request, &session, &database, request_id)
        }
        ("DELETE", path) if path.starts_with("/v1/slos/") => crate::alerting::slos_delete(
            &path["/v1/slos/".len()..],
            &session,
            &database,
            request_id,
        ),
        ("GET", "/v1/replication/wal/stream") => {
            crate::replication_api::wal_stream(request, &session, &database, request_id)
        }
        ("GET", "/v1/replication/status") => {
            crate::replication_api::status(&session, context, &database, request_id)
        }
        ("POST", "/v1/replication/follow") => {
            crate::replication_api::follow(request, &session, context, &database, request_id)
        }
        ("POST", "/v1/replication/fence") => {
            crate::replication_api::fence(request, &session, context, &database, request_id)
        }
        ("POST", "/v1/replication/promote") => {
            crate::replication_api::promote(request, &session, context, &database, request_id)
        }
        ("POST", "/v1/replication/lease/renew") => {
            crate::replication_api::renew_lease(request, &session, &database, request_id)
        }
        ("GET", "/v1/admin/databases") => {
            crate::admin_api::databases_list(&session, context, &database, request_id)
        }
        ("POST", "/v1/admin/databases") => {
            crate::admin_api::database_create(request, &session, context, &database, request_id)
        }
        ("DELETE", path) if path.starts_with("/v1/admin/databases/") => {
            crate::admin_api::database_drop(path, &session, context, &database, request_id)
        }
        ("GET", "/v1/admin/backups") => {
            crate::admin_api::backups_list(&session, context, &database, request_id)
        }
        ("POST", "/v1/admin/backups") => {
            crate::admin_api::backup_create(request, &session, context, &database, request_id)
        }
        ("POST", "/v1/admin/backups/verify") => {
            crate::admin_api::backup_verify(request, &session, context, &database, request_id)
        }
        ("POST", "/v1/admin/wal/archive") => {
            crate::admin_api::wal_archive(request, &session, context, &database, request_id)
        }
        ("POST", "/v1/admin/restore") => {
            crate::admin_api::restore(request, &session, context, &database, request_id)
        }
        ("GET", "/v1/admin/audit/verify") => {
            crate::admin_api::audit_verify(&session, &database, request_id)
        }
        ("GET", "/v1/admin/audit/events") => {
            crate::admin_api::audit_events(request, &session, &database, request_id)
        }
        ("GET", "/v1/admin/identities") => {
            crate::admin_api::identities(&session, context, &database, request_id)
        }
        ("POST", "/v1/admin/keys/column/rotate") => {
            crate::admin_api::column_key_rotate(&session, &database, request_id)
        }
        ("POST", "/v1/admin/keys/column/retire") => {
            crate::admin_api::column_key_retire(&session, &database, request_id)
        }
        ("POST", "/v1/admin/keys/storage/rotate") => {
            crate::admin_api::storage_key_rotate(request, &session, context, &database, request_id)
        }
        ("POST", "/v1/admin/keys/storage/retire") => {
            crate::admin_api::storage_key_retire(&session, &database, request_id)
        }
        ("POST", "/v1/auth/logout") => password_logout(request, context),
        ("POST", path) if path.starts_with("/v1/cancel/") => {
            cancel(path, tenant, session.user(), context, request_id)
        }
        (
            _,
            "/v1/traces" | "/v1/metrics" | "/v1/logs" | "/v1/profiles" | "/v1/apm/rum"
            | "/v1/apm/bootstrap",
        ) => method_not_allowed("POST", request_id),
        (_, "/v1/apm/sampling") => method_not_allowed("GET, PUT", request_id),
        (_, "/v1/replication/wal/stream" | "/v1/replication/status") => {
            method_not_allowed("GET", request_id)
        }
        (
            _,
            "/v1/replication/follow"
            | "/v1/replication/fence"
            | "/v1/replication/promote"
            | "/v1/replication/lease/renew",
        ) => method_not_allowed("POST", request_id),
        (_, "/v1/cluster/topology" | "/v1/cluster/catalog/sync" | "/v1/cluster/ccr/conflicts") => {
            method_not_allowed("GET", request_id)
        }
        (_, "/v1/cluster/raft/groups" | "/v1/cluster/ccr") => {
            method_not_allowed("GET, POST", request_id)
        }
        (_, path) if path.starts_with("/v1/cluster/schema/") => {
            method_not_allowed("GET", request_id)
        }
        (
            _,
            "/v1/cluster/catalog/replicate"
            | "/v1/cluster/nodes"
            | "/v1/cluster/shards"
            | "/v1/cluster/shards/split"
            | "/v1/cluster/shards/rebalance"
            | "/v1/cluster/insert"
            | "/v1/cluster/query"
            | "/v1/cluster/tx"
            | "/v1/cluster/tx/prepare"
            | "/v1/cluster/tx/commit"
            | "/v1/cluster/tx/abort"
            | "/v1/cluster/tx/forget"
            | "/v1/cluster/tx/recover"
            | "/v1/cluster/links"
            | "/v1/cluster/ccr/sync"
            | "/v1/cluster/ccr/feed/ensure"
            | "/v1/cluster/ccr/feed/read"
            | "/v1/cluster/ccr/feed/ack"
            | "/v1/cluster/dr/drill"
            | "/v1/cluster/dr/failover"
            | "/v1/cluster/dr/failback",
        ) => method_not_allowed("POST", request_id),
        (_, "/v1/query") => method_not_allowed("POST", request_id),
        (_, "/v1/search") => method_not_allowed("POST", request_id),
        (_, "/v1/suggest") => method_not_allowed("POST", request_id),
        (_, "/v1/prepare") => method_not_allowed("POST", request_id),
        (_, "/v1/execute") => method_not_allowed("POST", request_id),
        (_, path) if path.starts_with("/v1/prepared/") => method_not_allowed("DELETE", request_id),
        (_, "/v1/catalog") => method_not_allowed("GET", request_id),
        (_, "/v1/session") => method_not_allowed("GET", request_id),
        (_, "/v1/stats") => method_not_allowed("GET", request_id),
        (_, "/v1/admin/backups" | "/v1/admin/databases") => {
            method_not_allowed("GET, POST", request_id)
        }
        (_, path) if path.starts_with("/v1/admin/databases/") => {
            method_not_allowed("DELETE", request_id)
        }
        (_, "/v1/admin/audit/verify") => method_not_allowed("GET", request_id),
        (
            _,
            "/v1/admin/backups/verify"
            | "/v1/admin/wal/archive"
            | "/v1/admin/restore"
            | "/v1/admin/keys/column/rotate"
            | "/v1/admin/keys/column/retire"
            | "/v1/admin/keys/storage/rotate"
            | "/v1/admin/keys/storage/retire",
        ) => method_not_allowed("POST", request_id),
        (_, "/v1/auth/logout") => method_not_allowed("POST", request_id),
        (_, path) if path.starts_with("/v1/cancel/") => method_not_allowed("POST", request_id),
        _ => not_found(request_id),
    }
}

const JSON_CSP: &str = "default-src 'none'; frame-ancestors 'none'";
/// The Studio's policy. Style attributes are refused except one exact value,
/// `display: contents;`, which the command-menu component writes into its
/// markup; it is allowed by hash alone, never with `'unsafe-inline'`.
const STUDIO_CSP: &str = "default-src 'none'; script-src 'self'; style-src 'self'; style-src-attr 'unsafe-hashes' 'sha256-iaOezIDcQIoxCULa6FBKKuLUu09R7kG+Mlu+JVfU3Rw='; img-src 'self' data:; font-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'";

fn studio_asset(request: &HttpRequest, request_id: &str) -> Option<HttpResponse> {
    let Some(file) = crate::studio::lookup(request.path.as_str()) else {
        if request.path.starts_with("/studio/") {
            if request.method != "GET" && request.method != "HEAD" {
                return Some(method_not_allowed("GET, HEAD", request_id));
            }
            return Some(not_found(request_id));
        }
        return None;
    };
    if request.method != "GET" && request.method != "HEAD" {
        return Some(method_not_allowed("GET, HEAD", request_id));
    }
    let cache = if file.immutable {
        "public, max-age=31536000, immutable"
    } else {
        "no-cache"
    };
    Some(
        HttpResponse::static_asset(200, file.content_type, STUDIO_CSP, file.body.to_vec())
            .with_header("Cache-Control", cache),
    )
}

#[derive(Serialize)]
struct AuthProvidersResponse {
    password: bool,
    bearer: bool,
    sso: Vec<SsoProviderSummary>,
}

#[derive(Serialize)]
struct SsoProviderSummary {
    name: String,
    kind: &'static str,
}

fn auth_providers(context: &HttpContext) -> HttpResponse {
    let config = context.configuration.read();
    let mut sso = Vec::with_capacity(config.identity.oidc.len() + config.identity.saml.len());
    for oidc in &config.identity.oidc {
        sso.push(SsoProviderSummary {
            name: oidc.name.clone(),
            kind: "oidc",
        });
    }
    for saml in &config.identity.saml {
        sso.push(SsoProviderSummary {
            name: saml.name.clone(),
            kind: "saml",
        });
    }
    HttpResponse::json_value(
        200,
        &AuthProvidersResponse {
            password: true,
            bearer: true,
            sso,
        },
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PasswordLoginBody {
    username: String,
    password: String,
}

#[derive(Serialize)]
struct PasswordLoginResponse<'a> {
    token: &'a str,
    user: &'a str,
    roles: &'a [String],
    expires_in: u64,
}

fn password_login(
    request: &HttpRequest,
    peer: IpAddr,
    context: &HttpContext,
    request_id: &str,
) -> HttpResponse {
    if !is_json(request.header("content-type")) {
        return error_response(
            415,
            "unsupported_media_type",
            "the body must be application/json",
            Some(request_id),
            None,
        );
    }
    let body: PasswordLoginBody = match serde_json::from_slice(&request.body) {
        Ok(body) => body,
        Err(error) => {
            return error_response(
                400,
                "invalid_json",
                &format!("the body does not match the login contract: {error}"),
                Some(request_id),
                None,
            );
        }
    };
    let Some((identity, provider)) = authenticate_password(
        &context.configuration,
        Some(&context.identity),
        &body.username,
        &body.password,
    ) else {
        context.metrics.authentication_failed();
        if context.auth_limiter.lock().failed(peer) {
            return unauthorized(request_id, "invalid username or password");
        }
        return too_many_attempts(request_id);
    };
    context.auth_limiter.lock().succeeded(peer);
    let Some(signer) = context.identity.token_signer.as_ref() else {
        return error_response(
            500,
            "internal_error",
            "session signing is unavailable",
            Some(request_id),
            None,
        );
    };
    let Ok(token) = signer.mint(
        &identity.user,
        &identity.roles,
        identity.tenant,
        &identity.attributes,
        provider,
    ) else {
        return error_response(
            500,
            "internal_error",
            "the session token cannot be minted",
            Some(request_id),
            None,
        );
    };
    HttpResponse::json_value(
        200,
        &PasswordLoginResponse {
            token: &token,
            user: &identity.user,
            roles: &identity.roles,
            expires_in: signer.lifetime().as_secs(),
        },
    )
}

#[derive(Serialize)]
struct LogoutResponse {
    revoked: bool,
}

fn password_logout(request: &HttpRequest, context: &HttpContext) -> HttpResponse {
    let revoked = request
        .header("authorization")
        .and_then(bearer)
        .is_some_and(|token| context.identity.revoke_session(token));
    HttpResponse::json_value(200, &LogoutResponse { revoked })
}

#[derive(Serialize)]
struct SessionResponse {
    user: String,
    roles: Vec<String>,
    tenant: Option<u64>,
    database: String,
    databases: Vec<String>,
    can_manage: bool,
    version: &'static str,
    draining: bool,
}

fn session_info(
    session: &Session,
    database: &Arc<Database>,
    context: &HttpContext,
) -> HttpResponse {
    let can_manage =
        spyd_query::security::authorize_manage(database.catalog().as_ref(), session).is_ok();
    HttpResponse::json_value(
        200,
        &SessionResponse {
            user: session.user().to_owned(),
            roles: session.roles().to_vec(),
            tenant: session.tenant(),
            database: session.database_name().to_owned(),
            databases: context.databases.names(),
            can_manage,
            version: env!("CARGO_PKG_VERSION"),
            draining: context.draining.load(Ordering::Acquire),
        },
    )
}

#[derive(Serialize)]
struct PoolStatsResponse {
    active: u64,
    waiting: u64,
    max_workers: u64,
    max_waiting: u64,
    admitted_total: u64,
    completed_total: u64,
    refused_queue_full_total: u64,
    refused_timeout_total: u64,
    refused_cancelled_total: u64,
    wait_micros_total: u64,
    wait_micros_longest: u64,
}

#[derive(Serialize)]
struct StatsResponse {
    connections_total: u64,
    active_connections: u64,
    authentication_failures_total: u64,
    frames_rejected_total: u64,
    queries_total: u64,
    queries_failed_total: u64,
    queries_cancelled_total: u64,
    bytes_in_total: u64,
    bytes_out_total: u64,
    http_requests_total: u64,
    http_requests_failed_total: u64,
    prepared_created_total: u64,
    prepared_hits_total: u64,
    prepared_expired_total: u64,
    prepared_missed_total: u64,
    query_latency_buckets: Vec<u64>,
    query_latency_count: u64,
    query_latency_sum_micros: u64,
    pool: PoolStatsResponse,
}

fn stats(
    session: &Session,
    database: &Arc<Database>,
    context: &HttpContext,
    request_id: &str,
) -> HttpResponse {
    if let Err(error) = spyd_query::security::authorize_manage(database.catalog().as_ref(), session)
    {
        return query_error(&error, request_id, None);
    }
    let snapshot = context.metrics.snapshot();
    let pool = context.pool.snapshot();
    let max_waiting = context.pool.config().queue_depth as u64;
    HttpResponse::json_value(
        200,
        &StatsResponse {
            connections_total: snapshot.connections_total,
            active_connections: snapshot.active_connections,
            authentication_failures_total: snapshot.authentication_failures_total,
            frames_rejected_total: snapshot.frames_rejected_total,
            queries_total: snapshot.queries_total,
            queries_failed_total: snapshot.queries_failed_total,
            queries_cancelled_total: snapshot.queries_cancelled_total,
            bytes_in_total: snapshot.bytes_in_total,
            bytes_out_total: snapshot.bytes_out_total,
            http_requests_total: snapshot.http_requests_total,
            http_requests_failed_total: snapshot.http_requests_failed_total,
            prepared_created_total: snapshot.prepared_created_total,
            prepared_hits_total: snapshot.prepared_hits_total,
            prepared_expired_total: snapshot.prepared_expired_total,
            prepared_missed_total: snapshot.prepared_missed_total,
            query_latency_buckets: snapshot.query_latency_buckets,
            query_latency_count: snapshot.query_latency_count,
            query_latency_sum_micros: snapshot.query_latency_sum_micros,
            pool: PoolStatsResponse {
                active: pool.running,
                waiting: pool.waiting,
                max_workers: pool.workers,
                max_waiting,
                admitted_total: pool.admitted_total,
                completed_total: pool.completed_total,
                refused_queue_full_total: pool.refused_queue_full_total,
                refused_timeout_total: pool.refused_timeout_total,
                refused_cancelled_total: pool.refused_cancelled_total,
                wait_micros_total: pool.wait_micros_total,
                wait_micros_longest: pool.wait_micros_longest,
            },
        },
    )
}

/// The browser SSO surface: `/v1/auth/{name}/login` and
/// `/v1/auth/{name}/callback`.
///
/// Both routes are unauthenticated by definition (the IdP is the
/// authenticator), so both are charged to the shared per-peer failure limiter
/// and both answer a failure with the same generic 401. A success returns a
/// minted session token that the client then presents as a bearer token, which
/// is why nothing here needs a cookie or a session store.
fn auth_route(
    request: &HttpRequest,
    rest: &str,
    peer: IpAddr,
    context: &HttpContext,
    request_id: &str,
) -> HttpResponse {
    let Some((name, action)) = rest.rsplit_once('/') else {
        return not_found(request_id);
    };
    if name.is_empty() || name.len() > 128 || action.is_empty() {
        return not_found(request_id);
    }
    let Some(provider) = context.identity.sso_provider(name) else {
        // An unknown provider is a 404, not an authentication failure: it does
        // not consume the limiter and it does not reveal whether a name exists
        // to someone who could not read the configuration anyway.
        return not_found(request_id);
    };
    match (request.method.as_str(), action) {
        ("GET", "login") => {
            if !context.auth_limiter.lock().failed(peer) {
                return too_many_attempts(request_id);
            }
            match provider.begin() {
                Ok(super::identity::LoginResponse::Redirect(location)) => {
                    // The limiter entry is not cleared: a login start is cheap
                    // but unbounded, and a successful callback clears it.
                    HttpResponse::empty(302).with_header("Location", location)
                }
                Ok(super::identity::LoginResponse::AutoPost(html)) => {
                    let mut response = HttpResponse::html(200, html.into_bytes());
                    response.request_id = Some(request_id.to_owned());
                    response
                }
                Err(_) => generic_login_failure(request_id),
            }
        }
        ("GET", "callback") | ("POST", "callback") => {
            let parameters = match if request.method == "GET" {
                super::identity::httpclient::query_pairs(&request.query, 32)
            } else {
                // The SAML POST binding posts a form whose value is base64, so
                // its `+` is significant and must not become a space.
                String::from_utf8(request.body.clone())
                    .map_err(|_| "the callback body is not UTF-8".to_owned())
                    .and_then(|body| super::identity::httpclient::form_pairs_verbatim(&body, 32))
            } {
                Ok(parameters) => parameters,
                Err(_) => return generic_login_failure(request_id),
            };
            match provider.finish(&parameters) {
                Ok(session) => {
                    context.auth_limiter.lock().succeeded(peer);
                    #[derive(Serialize)]
                    struct LoginResponse<'a> {
                        token: &'a str,
                        user: &'a str,
                        expires_in: u64,
                    }
                    let mut response = HttpResponse::json_value(
                        200,
                        &LoginResponse {
                            token: &session.token,
                            user: &session.user,
                            expires_in: session.expires_in,
                        },
                    );
                    response.request_id = Some(request_id.to_owned());
                    response
                }
                Err(_) => generic_login_failure(request_id),
            }
        }
        (_, "login") => method_not_allowed("GET", request_id),
        (_, "callback") => method_not_allowed("GET, POST", request_id),
        _ => not_found(request_id),
    }
}

/// A login failure that reveals nothing beyond "no". It is the same body for a
/// bad state, a replayed state, an unsigned assertion, and a rejected password,
/// so the route cannot be used as an oracle for which part failed.
fn generic_login_failure(request_id: &str) -> HttpResponse {
    let mut response = error_response(
        401,
        "authentication_failed",
        "the login could not be completed",
        Some(request_id),
        None,
    );
    response.status = 401;
    response
}

fn too_many_attempts(request_id: &str) -> HttpResponse {
    error_response(
        429,
        "too_many_attempts",
        "too many authentication attempts; retry later",
        Some(request_id),
        None,
    )
    .with_header("Retry-After", "60")
}

fn authorized(
    request: &HttpRequest,
    peer: IpAddr,
    context: &HttpContext,
    request_id: &str,
) -> std::result::Result<ClientIdentity, HttpResponse> {
    let Some(header) = request.header("authorization") else {
        context.metrics.authentication_failed();
        return Err(unauthorized(request_id, "a bearer token is required"));
    };
    let Some(token) = bearer(header) else {
        context.metrics.authentication_failed();
        return Err(unauthorized(
            request_id,
            "the authorization scheme must be Bearer",
        ));
    };
    if let Some(identity) = authenticate(&context.configuration, Some(&context.identity), token) {
        context.auth_limiter.lock().succeeded(peer);
        return Ok(identity);
    }
    context.metrics.authentication_failed();
    if context.auth_limiter.lock().failed(peer) {
        Err(unauthorized(request_id, "authentication failed"))
    } else {
        Err(error_response(
            429,
            "too_many_attempts",
            "too many authentication failures; retry later",
            Some(request_id),
            None,
        )
        .with_header("Retry-After", "60"))
    }
}

fn bearer(header: &str) -> Option<&str> {
    let (scheme, token) = header.split_once(' ')?;
    if !scheme.eq_ignore_ascii_case("bearer") {
        return None;
    }
    let token = token.trim();
    (!token.is_empty()).then_some(token)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct QueryBody {
    sql: String,
    #[serde(default)]
    parameters: Vec<Value>,
    /// A client-chosen identifier, so the client can cancel the statement it
    /// started. The server assigns one when it is absent.
    #[serde(default)]
    query_id: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SearchBody {
    query: String,
    #[serde(default)]
    collections: Vec<String>,
    #[serde(default)]
    boost: HashMap<String, f64>,
    #[serde(default)]
    min_match: Option<u64>,
    #[serde(default)]
    take: Option<u64>,
    #[serde(default)]
    skip: Option<u64>,
    #[serde(default)]
    query_id: Option<u64>,
    #[serde(default)]
    distributed: bool,
    #[serde(default)]
    clusters: Vec<String>,
}

#[derive(Serialize)]
struct SearchHitResponse {
    collection: String,
    id: String,
    field: String,
    score: f64,
    snippet: String,
    highlights: BTreeMap<String, String>,
    document: serde_json::Value,
}

#[derive(Serialize)]
struct SearchResponse {
    query_id: u64,
    took_ms: u64,
    total: usize,
    facets: BTreeMap<String, usize>,
    hits: Vec<SearchHitResponse>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SuggestBody {
    prefix: String,
    #[serde(default)]
    collections: Vec<String>,
    #[serde(default)]
    take: Option<u64>,
    #[serde(default)]
    query_id: Option<u64>,
}

#[derive(Serialize)]
struct SuggestItemResponse {
    term: String,
    collection: String,
    documents: u64,
    frequency: u64,
}

#[derive(Serialize)]
struct SuggestResponse {
    query_id: u64,
    took_ms: u64,
    suggestions: Vec<SuggestItemResponse>,
}

#[derive(Serialize)]
struct QueryResponse {
    query_id: u64,
    columns: Vec<ColumnResponse>,
    /// The rows, through the compact serializer: a scalar is written as itself
    /// rather than as a tagged object, which is what keeps a large result the
    /// size a client expects.
    rows: RowsBody,
    affected: u64,
    message: Option<String>,
    elapsed_ms: u64,
}

#[derive(Serialize)]
struct ColumnResponse {
    name: String,
    data_type: String,
}

const MAX_PREPARED_STATEMENTS: usize = 2048;
const MAX_PREPARED_PER_OWNER: usize = 128;
const MAX_PREPARED_BYTES: usize = 64 * 1024 * 1024;
const MAX_PREPARED_BYTES_PER_OWNER: usize = 8 * 1024 * 1024;
const PREPARED_TTL: Duration = Duration::from_secs(30 * 60);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PrepareBody {
    sql: String,
}

#[derive(Serialize)]
struct PrepareResponse {
    statement_id: u64,
    read_only: bool,
    parameters: ParametersResponse,
    columns: Vec<ColumnResponse>,
}

#[derive(Serialize)]
struct ParametersResponse {
    positional: usize,
    named: Vec<String>,
    types: Vec<Option<String>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ExecuteBody {
    statement_id: u64,
    #[serde(default)]
    parameters: Vec<Value>,
    #[serde(default)]
    query_id: Option<u64>,
}

#[derive(Serialize)]
struct CloseResponse {
    closed: bool,
}

/// Bounded, expiring cache of prepared statements shared by HTTP and SpydWire.
pub(crate) struct PreparedCache {
    next_id: u64,
    clock: u64,
    bytes: usize,
    entries: HashMap<u64, PreparedEntry>,
}

pub(crate) struct PreparedEntry {
    pub(crate) statement: Arc<PreparedStatement>,
    pub(crate) columns: Arc<[crate::protocol::Column]>,
    pub(crate) owner: String,
    pub(crate) tenant: Option<u64>,
    pub(crate) database: String,
    pub(crate) fingerprint: String,
    last_used: u64,
    pub(crate) created: Instant,
    bytes: usize,
}

pub(crate) enum PreparedLookupError {
    NotFound,
    Expired,
}

impl PreparedCache {
    pub(crate) fn new() -> PreparedCache {
        // Keep generated identifiers in the positive i64 range so every SDK,
        // including Java's signed long, can parse them without unsigned
        // arithmetic. The space is still 63 random bits plus a counter.
        let seed = (RandomState::new().build_hasher().finish() & i64::MAX as u64) | 1;
        PreparedCache {
            next_id: seed,
            clock: 0,
            bytes: 0,
            entries: HashMap::new(),
        }
    }

    pub(crate) fn insert_statement(
        &mut self,
        statement: Arc<PreparedStatement>,
        owner: &str,
        tenant: Option<u64>,
        database: &str,
        fingerprint: &str,
        bytes: usize,
    ) -> (u64, Arc<[crate::protocol::Column]>) {
        let columns: Arc<[crate::protocol::Column]> = statement
            .columns()
            .into_iter()
            .map(|column| crate::protocol::Column {
                name: column.name,
                data_type: format!("{:?}", column.data_type),
            })
            .collect::<Vec<_>>()
            .into();
        let entry = PreparedEntry {
            statement,
            columns: Arc::clone(&columns),
            owner: owner.to_owned(),
            tenant,
            database: database.to_owned(),
            fingerprint: fingerprint.to_owned(),
            last_used: 0,
            created: Instant::now(),
            bytes,
        };
        let id = self.insert(entry);
        (id, columns)
    }

    pub(crate) fn lookup_statement(
        &mut self,
        statement_id: u64,
        owner: &str,
        tenant: Option<u64>,
        database: &str,
        fingerprint: &str,
        generation: u64,
    ) -> std::result::Result<
        (Arc<PreparedStatement>, Arc<[crate::protocol::Column]>),
        PreparedLookupError,
    > {
        let Some(entry) = self.entries.get(&statement_id) else {
            return Err(PreparedLookupError::NotFound);
        };
        if entry.owner.as_str() != owner || entry.tenant != tenant || entry.database != database {
            return Err(PreparedLookupError::NotFound);
        }
        let expired = entry.created.elapsed() > PREPARED_TTL
            || entry.statement.catalog_generation() != generation
            || entry.fingerprint != fingerprint;
        if expired {
            if let Some(removed) = self.entries.remove(&statement_id) {
                self.bytes = self.bytes.saturating_sub(removed.bytes);
            }
            return Err(PreparedLookupError::Expired);
        }
        let statement = Arc::clone(&entry.statement);
        let columns = Arc::clone(&entry.columns);
        self.touch(statement_id);
        Ok((statement, columns))
    }

    pub(crate) fn remove_owned(
        &mut self,
        statement_id: u64,
        owner: &str,
        tenant: Option<u64>,
        database: &str,
    ) -> bool {
        let Some(entry) = self.entries.get(&statement_id) else {
            return false;
        };
        if entry.owner.as_str() != owner || entry.tenant != tenant || entry.database != database {
            return false;
        }
        if let Some(removed) = self.entries.remove(&statement_id) {
            self.bytes = self.bytes.saturating_sub(removed.bytes);
        }
        true
    }

    fn insert(&mut self, entry: PreparedEntry) -> u64 {
        let owner = entry.owner.clone();
        let tenant = entry.tenant;
        let bytes = entry.bytes;
        loop {
            let (owned, owned_bytes) = self.owner_usage(&owner, tenant);
            if owned < MAX_PREPARED_PER_OWNER
                && owned_bytes.saturating_add(bytes) <= MAX_PREPARED_BYTES_PER_OWNER
            {
                break;
            }
            if !self.evict_oldest_for(&owner, tenant) {
                break;
            }
        }
        while self.entries.len() >= MAX_PREPARED_STATEMENTS
            || self.bytes.saturating_add(bytes) > MAX_PREPARED_BYTES
        {
            if !self.evict_oldest() {
                break;
            }
        }
        self.clock = self.clock.wrapping_add(1);
        let mut entry = entry;
        entry.last_used = self.clock;
        let mut id = self.next_id;
        loop {
            id = id.wrapping_add(1) & i64::MAX as u64;
            if id == 0 {
                id = 1;
            }
            if !self.entries.contains_key(&id) {
                break;
            }
        }
        self.next_id = id;
        self.bytes = self.bytes.saturating_add(entry.bytes);
        self.entries.insert(id, entry);
        id
    }

    fn owner_usage(&self, owner: &str, tenant: Option<u64>) -> (usize, usize) {
        self.entries
            .values()
            .filter(|entry| entry.owner == owner && entry.tenant == tenant)
            .fold((0, 0), |(count, bytes), entry| {
                (count + 1, bytes.saturating_add(entry.bytes))
            })
    }

    fn touch(&mut self, id: u64) {
        self.clock = self.clock.wrapping_add(1);
        if let Some(entry) = self.entries.get_mut(&id) {
            entry.last_used = self.clock;
        }
    }

    fn evict_oldest_for(&mut self, owner: &str, tenant: Option<u64>) -> bool {
        let oldest = self
            .entries
            .iter()
            .filter(|(_, entry)| entry.owner == owner && entry.tenant == tenant)
            .min_by_key(|(_, entry)| entry.last_used)
            .map(|(id, _)| *id);
        if let Some(id) = oldest
            && let Some(entry) = self.entries.remove(&id)
        {
            self.bytes = self.bytes.saturating_sub(entry.bytes);
            return true;
        }
        false
    }

    fn evict_oldest(&mut self) -> bool {
        let oldest = self
            .entries
            .iter()
            .min_by_key(|(_, entry)| entry.last_used)
            .map(|(id, _)| *id);
        if let Some(id) = oldest
            && let Some(entry) = self.entries.remove(&id)
        {
            self.bytes = self.bytes.saturating_sub(entry.bytes);
            return true;
        }
        false
    }
}

fn prepare(
    request: &HttpRequest,
    session: &Session,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if !is_json(request.header("content-type")) {
        return error_response(
            415,
            "unsupported_media_type",
            "the body must be application/json",
            Some(request_id),
            None,
        );
    }
    let body: PrepareBody = match serde_json::from_slice(&request.body) {
        Ok(body) => body,
        Err(error) => {
            return error_response(
                400,
                "invalid_json",
                &format!("the body does not match the prepare contract: {error}"),
                Some(request_id),
                None,
            );
        }
    };
    if body.sql.trim().is_empty() {
        return error_response(
            400,
            "invalid_request",
            "`sql` must not be empty",
            Some(request_id),
            None,
        );
    }
    if body.sql.len() > MAX_STATEMENT_BYTES {
        return error_response(
            413,
            "statement_too_large",
            "the statement exceeds one mebibyte",
            Some(request_id),
            None,
        );
    }
    let statement = match database.prepare_as(session, &body.sql) {
        Ok(statement) => statement,
        Err(error) => return query_error(&error, request_id, None),
    };
    let read_only = statement.read_only();
    let parameters = statement.parameters();
    let parameters = ParametersResponse {
        positional: parameters.positional,
        named: parameters.named.clone(),
        types: parameters
            .types
            .iter()
            .map(|value| value.as_ref().map(|kind| format!("{kind:?}")))
            .collect(),
    };
    let (statement_id, cached_columns) = context.prepared.lock().insert_statement(
        Arc::new(statement),
        session.user(),
        session.tenant(),
        session.database_name(),
        &session.security_fingerprint(),
        body.sql.len().saturating_add(4096),
    );
    let columns = cached_columns
        .iter()
        .map(|column| ColumnResponse {
            name: column.name.clone(),
            data_type: column.data_type.clone(),
        })
        .collect();
    context.metrics.prepared_created();
    let response = PrepareResponse {
        statement_id,
        read_only,
        parameters,
        columns,
    };
    let bytes = match serde_json::to_vec(&response) {
        Ok(bytes) => bytes,
        Err(_) => {
            return error_response(
                500,
                "internal_error",
                "the prepared statement cannot be encoded",
                Some(request_id),
                None,
            );
        }
    };
    HttpResponse::json(200, bytes)
}

fn execute_prepared(
    request: &HttpRequest,
    session: &Session,
    tenant: Option<u64>,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if !is_json(request.header("content-type")) {
        return error_response(
            415,
            "unsupported_media_type",
            "the body must be application/json",
            Some(request_id),
            None,
        );
    }
    let body: ExecuteBody = match serde_json::from_slice(&request.body) {
        Ok(body) => body,
        Err(error) => {
            return error_response(
                400,
                "invalid_json",
                &format!("the body does not match the execute contract: {error}"),
                Some(request_id),
                None,
            );
        }
    };
    if body.statement_id == 0 {
        return error_response(
            400,
            "invalid_request",
            "`statement_id` must be positive",
            Some(request_id),
            None,
        );
    }
    let fingerprint = session.security_fingerprint();
    let generation = database.catalog_generation();
    let statement = match context.prepared.lock().lookup_statement(
        body.statement_id,
        session.user(),
        tenant,
        session.database_name(),
        &fingerprint,
        generation,
    ) {
        Ok((statement, _)) => {
            context.metrics.prepared_hit();
            statement
        }
        Err(PreparedLookupError::NotFound) => {
            context.metrics.prepared_missed();
            return error_response(
                404,
                "statement_not_found",
                "the prepared statement does not exist",
                Some(request_id),
                None,
            );
        }
        Err(PreparedLookupError::Expired) => {
            context.metrics.prepared_expired();
            return error_response(
                409,
                "statement_expired",
                "the prepared statement has expired; prepare it again",
                Some(request_id),
                None,
            );
        }
    };
    execute_and_respond(
        context,
        session,
        tenant,
        request_id,
        body.query_id,
        |token| {
            database.execute_prepared_as(
                session,
                &statement,
                &body.parameters,
                &HashMap::new(),
                Some(token),
            )
        },
    )
}

fn close_prepared(
    path: &str,
    tenant: Option<u64>,
    session: &Session,
    context: &HttpContext,
    request_id: &str,
) -> HttpResponse {
    let Some(statement_id) = path
        .strip_prefix("/v1/prepared/")
        .and_then(|rest| rest.parse::<u64>().ok())
    else {
        return not_found(request_id);
    };
    if !context.prepared.lock().remove_owned(
        statement_id,
        session.user(),
        tenant,
        session.database_name(),
    ) {
        return error_response(
            404,
            "statement_not_found",
            "the prepared statement does not exist",
            Some(request_id),
            None,
        );
    }
    match serde_json::to_vec(&CloseResponse { closed: true }) {
        Ok(bytes) => HttpResponse::json(200, bytes),
        Err(_) => error_response(
            500,
            "internal_error",
            "the close response cannot be encoded",
            Some(request_id),
            None,
        ),
    }
}

/// Fleet views are for cluster administrators and for read-only monitoring
/// identities (a `monitor` role), such as a hub's telemetry credential.
fn require_fleet_reader(
    session: &Session,
    request_id: &str,
) -> std::result::Result<(), HttpResponse> {
    let monitor = session
        .roles()
        .iter()
        .any(|role| role.eq_ignore_ascii_case("monitor"));
    if monitor || crate::cluster::is_cluster_admin(session) {
        Ok(())
    } else {
        Err(error_response(
            403,
            "forbidden",
            "fleet monitoring needs cluster administration or the monitor role",
            Some(request_id),
            None,
        ))
    }
}

fn open_stream(
    context: &HttpContext,
    session: &Session,
    kind: crate::stream_hub::StreamKind,
    request_id: &str,
) -> HttpResponse {
    if let Err(response) = require_fleet_reader(session, request_id) {
        return response;
    }
    let Some(permit) = context.streams.try_reserve() else {
        return error_response(
            503,
            "too_many_streams",
            "this server is already serving its limit of live streams",
            Some(request_id),
            None,
        );
    };
    HttpResponse::event_stream(kind, permit)
}

/// `GET /v1/cluster/fleet/publish`: a cluster that cannot be dialled opens
/// this and then writes its telemetry events. Only the `inbound_user` of the
/// named link may publish under that name.
fn accept_publisher(
    request: &HttpRequest,
    session: &Session,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    let refuse = |status: u16, code: &str, message: &str| {
        error_response(status, code, message, Some(request_id), None)
    };
    let Some(name) = request.header("x-spyd-cluster-name") else {
        return refuse(
            400,
            "invalid_request",
            "X-Spyd-Cluster-Name names the link this cluster publishes as",
        );
    };
    let Ok(catalog) = spyd_query::sharding::ShardCatalog::load(database.engine()) else {
        return refuse(503, "unavailable", "the cluster catalog could not be read");
    };
    // One answer for "no such link", "not a dial-in link" and "another
    // user's link", so a publisher cannot probe which links exist.
    let allowed = catalog.links.get(name).is_some_and(|link| {
        crate::fleet::is_inbound(link)
            && link.inbound_user.as_deref().is_some_and(|user| {
                crate::cluster::constant_time_eq(user.as_bytes(), session.user().as_bytes())
            })
    });
    if !allowed {
        return refuse(
            403,
            "forbidden",
            "this identity may not publish under that cluster name",
        );
    }
    if context.draining.load(Ordering::Acquire) {
        return refuse(503, "unavailable", "the hub is shutting down");
    }
    match context.fleet.inbound_accept(name) {
        Ok(generation) => {
            let mut response = HttpResponse::json(200, Vec::new());
            response.content_type = "text/event-stream; charset=utf-8";
            response.stream = Some(Box::new(Upgrade::Publisher(name.to_owned(), generation)));
            response.with_header("Cache-Control", "no-cache")
        }
        Err(crate::fleet::InboundAcceptError::AtCapacity) => refuse(
            503,
            "too_many_publishers",
            "this hub is already reading its limit of publishing clusters",
        ),
        // The link was created a moment ago and the hub has not picked it up.
        Err(crate::fleet::InboundAcceptError::NotReady) => refuse(
            503,
            "unavailable",
            "the hub is not ready for this cluster yet; retry",
        ),
    }
}

impl HttpContext {
    fn fleet_local_summary(&self) -> Vec<u8> {
        let summary = self.fleet.snapshot_json(0, 1);
        serde_json::to_vec(&summary["clusters"][0]["summary"]).unwrap_or_default()
    }
}

fn query(
    request: &HttpRequest,
    session: &Session,
    tenant: Option<u64>,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if !is_json(request.header("content-type")) {
        return error_response(
            415,
            "unsupported_media_type",
            "the body must be application/json",
            Some(request_id),
            None,
        );
    }
    let body: QueryBody = match serde_json::from_slice(&request.body) {
        Ok(body) => body,
        Err(error) => {
            return error_response(
                400,
                "invalid_json",
                &format!("the body does not match the query contract: {error}"),
                Some(request_id),
                None,
            );
        }
    };
    if body.sql.trim().is_empty() {
        return error_response(
            400,
            "invalid_request",
            "`sql` must not be empty",
            Some(request_id),
            None,
        );
    }
    if body.sql.len() > MAX_STATEMENT_BYTES {
        return error_response(
            413,
            "statement_too_large",
            "the statement exceeds one mebibyte",
            Some(request_id),
            None,
        );
    }
    // A coordinator forwarding part of a distributed statement says which
    // rules it decided under. Never answer under different ones.
    if let Some(expected) = request.header(crate::security_sync::HEADER) {
        let actual = database.security_fingerprint_for(&body.sql);
        if !crate::cluster::constant_time_eq(expected.as_bytes(), actual.as_bytes()) {
            return error_response(
                409,
                crate::security_sync::MISMATCH,
                "this node's roles or policies for the statement differ from the coordinator's",
                Some(request_id),
                None,
            );
        }
    }
    if let Ok(parsed) = spyd_query::parse_statement(&body.sql)
        && matches!(
            spyd_query::statement_need(&parsed),
            spyd_query::StatementNeed::Write
        )
        && let Err(resp) = crate::replication_api::ensure_not_fenced(database, request_id)
    {
        return resp;
    }
    execute_and_respond(
        context,
        session,
        tenant,
        request_id,
        body.query_id,
        |token| database.execute_with_as_cancellable(session, &body.sql, &body.parameters, token),
    )
}

fn is_valid_search_collection_pattern(pattern: &str) -> bool {
    if pattern.is_empty() || pattern.len() > 128 {
        return false;
    }
    if pattern.starts_with('.') || pattern.ends_with('.') || pattern.contains("..") {
        return false;
    }
    let dots = pattern.bytes().filter(|&b| b == b'.').count();
    if dots > 1 {
        return false;
    }
    pattern
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '*' | '-'))
}

fn is_valid_search_field_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn search(
    request: &HttpRequest,
    session: &Session,
    tenant: Option<u64>,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if !is_json(request.header("content-type")) {
        return error_response(
            415,
            "unsupported_media_type",
            "the body must be application/json",
            Some(request_id),
            None,
        );
    }
    let body: SearchBody = match serde_json::from_slice(&request.body) {
        Ok(body) => body,
        Err(error) => {
            return error_response(
                400,
                "invalid_json",
                &format!("the body does not match the search contract: {error}"),
                Some(request_id),
                None,
            );
        }
    };
    if body.query.trim().is_empty() || body.query.len() > 4096 {
        return error_response(
            400,
            "invalid_request",
            "`query` must be non-empty and at most 4096 bytes",
            Some(request_id),
            None,
        );
    }
    for coll in &body.collections {
        if !is_valid_search_collection_pattern(coll) {
            return error_response(
                400,
                "invalid_request",
                &format!("invalid collection target `{coll}`"),
                Some(request_id),
                None,
            );
        }
    }
    let mut boosts: Vec<(String, f64)> = body.boost.into_iter().collect();
    boosts.sort_by(|a, b| a.0.cmp(&b.0));
    for (field, weight) in &boosts {
        if !is_valid_search_field_name(field) {
            return error_response(
                400,
                "invalid_request",
                &format!("invalid boost field `{field}`"),
                Some(request_id),
                None,
            );
        }
        if !weight.is_finite() || *weight <= 0.0 || *weight > 1000.0 {
            return error_response(
                400,
                "invalid_request",
                "boost weights must be finite numbers in (0, 1000]",
                Some(request_id),
                None,
            );
        }
    }
    if let Some(m) = body.min_match
        && (m == 0 || m > 64)
    {
        return error_response(
            400,
            "invalid_request",
            "`min_match` must be in 1..=64",
            Some(request_id),
            None,
        );
    }
    if let Some(t) = body.take
        && (t == 0 || t > 1000)
    {
        return error_response(
            400,
            "invalid_request",
            "`take` must be in 1..=1000",
            Some(request_id),
            None,
        );
    }
    if let Some(s) = body.skip
        && s > 100_000
    {
        return error_response(
            400,
            "invalid_request",
            "`skip` must be at most 100000",
            Some(request_id),
            None,
        );
    }

    if body.distributed || !body.clusters.is_empty() {
        let boost_map: HashMap<String, f64> = boosts.into_iter().collect();
        return crate::cluster::distributed_search(
            request,
            crate::cluster::DistributedSearchParams {
                query: &body.query,
                collections: &body.collections,
                boost: &boost_map,
                min_match: body.min_match,
                take: body.take,
                skip: body.skip,
                query_id: body.query_id,
                clusters: &body.clusters,
            },
            session,
            context,
            database,
            request_id,
        );
    }

    let mut sql = String::from("search $1");
    if !body.collections.is_empty() {
        sql.push_str(" in (");
        for (i, coll) in body.collections.iter().enumerate() {
            if i > 0 {
                sql.push_str(", ");
            }
            sql.push('"');
            sql.push_str(coll);
            sql.push('"');
        }
        sql.push(')');
    }
    if !boosts.is_empty() {
        sql.push_str(" boost (");
        for (i, (field, weight)) in boosts.iter().enumerate() {
            if i > 0 {
                sql.push_str(", ");
            }
            sql.push_str(field);
            sql.push_str(": ");
            sql.push_str(&weight.to_string());
        }
        sql.push(')');
    }
    if let Some(m) = body.min_match {
        sql.push_str(&format!(" min_match {m}"));
    }
    if let Some(t) = body.take {
        sql.push_str(&format!(" take {t}"));
    }
    if let Some(s) = body.skip {
        sql.push_str(&format!(" skip {s}"));
    }

    let params = [Value::Text(Arc::from(body.query.as_str()))];
    let (query_id, result, elapsed) = match run_with_quotas(
        context,
        session,
        tenant,
        request_id,
        body.query_id,
        "http.search",
        |token| database.execute_with_as_cancellable(session, &sql, &params, token),
    ) {
        Ok(ok) => ok,
        Err(response) => return response,
    };

    let mut facets: BTreeMap<String, usize> = BTreeMap::new();
    let mut hits = Vec::with_capacity(result.rows.len());
    let highlight_opts = spyd_query::search::HighlightOptions::default();
    for row in &result.rows {
        let collection = match row.first() {
            Some(Value::Text(s) | Value::String(s)) => s.to_string(),
            _ => String::new(),
        };
        let id = match row.get(1) {
            Some(Value::Text(s) | Value::String(s)) => s.to_string(),
            _ => String::new(),
        };
        let field = match row.get(2) {
            Some(Value::Text(s) | Value::String(s)) => s.to_string(),
            _ => String::new(),
        };
        let score = match row.get(3) {
            Some(Value::F64(f)) => *f,
            _ => 0.0,
        };
        let snippet = match row.get(4) {
            Some(Value::Text(s) | Value::String(s)) => s.to_string(),
            _ => String::new(),
        };
        let document = match row.get(5) {
            Some(Value::Text(s) | Value::String(s)) => {
                serde_json::from_str::<serde_json::Value>(s).unwrap_or(serde_json::Value::Null)
            }
            _ => serde_json::Value::Null,
        };
        let mut highlights = BTreeMap::new();
        if let serde_json::Value::Object(ref map) = document {
            for (field_name, value) in map {
                let Some(raw_text) = value.as_str() else {
                    continue;
                };
                let highlighted = if raw_text.chars().count() <= 220 {
                    spyd_query::search::highlight_partial(raw_text, &body.query, &highlight_opts)
                        .ok()
                } else {
                    spyd_query::search::snippet_partial(raw_text, &body.query, 220).ok()
                };
                if let Some(rendered) = highlighted
                    && rendered.contains(&highlight_opts.before)
                {
                    highlights.insert(field_name.clone(), rendered);
                }
            }
        }
        *facets.entry(collection.clone()).or_insert(0) += 1;
        hits.push(SearchHitResponse {
            collection,
            id,
            field,
            score,
            snippet,
            highlights,
            document,
        });
    }
    let response = SearchResponse {
        query_id,
        took_ms: elapsed.as_millis() as u64,
        total: hits.len(),
        facets,
        hits,
    };
    send_limited_json(context, request_id, query_id, &response)
}

fn suggest(
    request: &HttpRequest,
    session: &Session,
    tenant: Option<u64>,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if !is_json(request.header("content-type")) {
        return error_response(
            415,
            "unsupported_media_type",
            "the body must be application/json",
            Some(request_id),
            None,
        );
    }
    let body: SuggestBody = match serde_json::from_slice(&request.body) {
        Ok(body) => body,
        Err(error) => {
            return error_response(
                400,
                "invalid_json",
                &format!("the body does not match the suggest contract: {error}"),
                Some(request_id),
                None,
            );
        }
    };
    if body.prefix.trim().is_empty() || body.prefix.len() > 256 {
        return error_response(
            400,
            "invalid_request",
            "`prefix` must be non-empty and at most 256 bytes",
            Some(request_id),
            None,
        );
    }
    for coll in &body.collections {
        if !is_valid_search_collection_pattern(coll) {
            return error_response(
                400,
                "invalid_request",
                &format!("invalid collection target `{coll}`"),
                Some(request_id),
                None,
            );
        }
    }
    if let Some(t) = body.take
        && (t == 0 || t > 100)
    {
        return error_response(
            400,
            "invalid_request",
            "`take` must be in 1..=100",
            Some(request_id),
            None,
        );
    }

    let mut sql = String::from("suggest $1");
    if !body.collections.is_empty() {
        sql.push_str(" in (");
        for (i, coll) in body.collections.iter().enumerate() {
            if i > 0 {
                sql.push_str(", ");
            }
            sql.push('"');
            sql.push_str(coll);
            sql.push('"');
        }
        sql.push(')');
    }
    if let Some(t) = body.take {
        sql.push_str(&format!(" take {t}"));
    }

    let params = [Value::Text(Arc::from(body.prefix.as_str()))];
    let (query_id, result, elapsed) = match run_with_quotas(
        context,
        session,
        tenant,
        request_id,
        body.query_id,
        "http.suggest",
        |token| database.execute_with_as_cancellable(session, &sql, &params, token),
    ) {
        Ok(ok) => ok,
        Err(response) => return response,
    };

    let mut suggestions = Vec::with_capacity(result.rows.len());
    for row in &result.rows {
        let term = match row.first() {
            Some(Value::Text(s) | Value::String(s)) => s.to_string(),
            _ => String::new(),
        };
        let collection = match row.get(1) {
            Some(Value::Text(s) | Value::String(s)) => s.to_string(),
            _ => String::new(),
        };
        let documents = match row.get(2) {
            Some(Value::U64(n)) => *n,
            Some(Value::I64(n)) if *n >= 0 => *n as u64,
            _ => 0,
        };
        let frequency = match row.get(3) {
            Some(Value::U64(n)) => *n,
            Some(Value::I64(n)) if *n >= 0 => *n as u64,
            _ => 0,
        };
        suggestions.push(SuggestItemResponse {
            term,
            collection,
            documents,
            frequency,
        });
    }
    let response = SuggestResponse {
        query_id,
        took_ms: elapsed.as_millis() as u64,
        suggestions,
    };
    send_limited_json(context, request_id, query_id, &response)
}

fn execute_and_respond(
    context: &HttpContext,
    session: &Session,
    tenant: Option<u64>,
    request_id: &str,
    query_id: Option<u64>,
    run: impl FnOnce(&CancellationToken) -> spyd_core::SpydResult<spyd_query::QueryResult>,
) -> HttpResponse {
    let (query_id, result, elapsed) = match run_with_quotas(
        context,
        session,
        tenant,
        request_id,
        query_id,
        "http.query",
        run,
    ) {
        Ok(ok) => ok,
        Err(response) => return response,
    };
    let response = QueryResponse {
        query_id,
        columns: result
            .columns
            .iter()
            .map(|column| ColumnResponse {
                name: column.name.clone(),
                data_type: format!("{:?}", column.data_type),
            })
            .collect(),
        rows: RowsBody(result.rows),
        affected: result.affected,
        message: result.message,
        elapsed_ms: elapsed.as_millis() as u64,
    };
    send_limited_json(context, request_id, query_id, &response)
}

fn run_with_quotas(
    context: &HttpContext,
    session: &Session,
    tenant: Option<u64>,
    request_id: &str,
    query_id: Option<u64>,
    span_name: &str,
    run: impl FnOnce(&CancellationToken) -> spyd_core::SpydResult<spyd_query::QueryResult>,
) -> std::result::Result<(u64, spyd_query::QueryResult, Duration), HttpResponse> {
    let quotas = context.configuration.read().tenant_quotas.clone();
    let _query_guard = match tenant {
        Some(tenant) => match acquire_tenant_query(&context.tenant_usage, tenant, &quotas) {
            Ok(guard) => guard,
            Err(()) => {
                return Err(error_response(
                    429,
                    "tenant_query_limit",
                    "the tenant active-query quota is exhausted",
                    Some(request_id),
                    None,
                ));
            }
        },
        None => None,
    };
    let workload_quotas = context.configuration.read().workload_quotas.clone();
    let _workload_query_guard = match workload_of(session) {
        Some(workload) => {
            match acquire_workload_query(&context.workload_usage, workload, &workload_quotas) {
                Ok(guard) => guard,
                Err(()) => {
                    return Err(error_response(
                        429,
                        "workload_query_limit",
                        "the workload active-query quota is exhausted",
                        Some(request_id),
                        None,
                    ));
                }
            }
        }
        None => None,
    };
    let query_id = match query_id {
        Some(0) => {
            return Err(error_response(
                400,
                "invalid_request",
                "`query_id` must be positive",
                Some(request_id),
                None,
            ));
        }
        Some(id) => id,
        None => context.next_query.fetch_add(1, Ordering::Relaxed),
    };
    let token = CancellationToken::new();
    let slot = match context.pool.acquire(false, &token) {
        Ok(slot) => slot,
        Err(refused) => {
            return Err(error_response(
                503,
                "statements_busy",
                &refused.message(context.pool.waiting(), context.pool.config().queue_timeout),
                Some(request_id),
                None,
            ));
        }
    };
    {
        let mut cancellations = context.cancellations.lock();
        if cancellations.contains_key(&query_id) {
            return Err(error_response(
                409,
                "query_id_in_use",
                "another statement is already using this query_id",
                Some(request_id),
                Some(query_id),
            ));
        }
        cancellations.insert(
            query_id,
            RunningQuery {
                tenant,
                user: session.user().to_owned(),
                token: token.clone(),
            },
        );
    }
    let _registration = Registration {
        cancellations: Arc::clone(&context.cancellations),
        query_id,
    };
    let started = Instant::now();
    let trace_started = crate::otlp::now_unix_nanos();
    let result = run(&token);
    drop(slot);
    let elapsed = started.elapsed();
    let cancelled = matches!(&result, Err(SpydError::Query(QueryError::Cancelled)));
    let failed = result.is_err();
    context.metrics.query(elapsed, cancelled, failed);
    if let Some(otlp) = context.otlp.as_ref() {
        otlp.record_span(
            span_name,
            vec![
                ("request_id".to_owned(), request_id.to_owned()),
                ("query_id".to_owned(), query_id.to_string()),
                ("user".to_owned(), session.user().to_owned()),
                (
                    "tenant".to_owned(),
                    tenant.map(|tenant| tenant.to_string()).unwrap_or_default(),
                ),
            ],
            trace_started,
            crate::otlp::now_unix_nanos(),
            failed,
        );
    }
    match result {
        Ok(result) => Ok((query_id, result, elapsed)),
        Err(error) => Err(query_error(&error, request_id, Some(query_id))),
    }
}

fn send_limited_json<T: Serialize>(
    context: &HttpContext,
    request_id: &str,
    query_id: u64,
    value: &T,
) -> HttpResponse {
    let maximum = context
        .configuration
        .read()
        .http_max_response_bytes
        .min(MAX_RESPONSE_BYTES);
    let mut body = LimitedBody::new(maximum);
    if serde_json::to_writer(&mut body, value).is_err() {
        if body.exceeded {
            return error_response(
                413,
                "response_too_large",
                &format!(
                    "the result exceeds http_max_response_bytes ({maximum}); narrow the statement or raise the limit"
                ),
                Some(request_id),
                Some(query_id),
            );
        }
        return error_response(
            500,
            "internal_error",
            "the result cannot be encoded",
            Some(request_id),
            Some(query_id),
        );
    }
    HttpResponse::json(200, body.bytes).with_header("X-Spyd-Query-Id", query_id.to_string())
}

struct LimitedBody {
    bytes: Vec<u8>,
    limit: usize,
    exceeded: bool,
}

/// A result's rows, serialized with each value written as a plain JSON scalar.
///
/// Serde's derived form of [`Value`] is an externally tagged enum, so a result
/// of 200 000 rows becomes 1.2 million objects of the shape `{"U64":123}`. That
/// is the whole difference between the engine's 18 ms and the 340 ms a client
/// waits: the encoding, not the query. This writes the scalar the value names —
/// `null`, `true`, `123`, `1.5`, `"text"` — and keeps the tagged form only for
/// a shape that is not a plain scalar.
#[derive(Clone)]
struct RowsBody(Vec<Vec<Value>>);

impl Serialize for RowsBody {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeSeq;
        let mut sequence = serializer.serialize_seq(Some(self.0.len()))?;
        for row in &self.0 {
            sequence.serialize_element(&RowCells(row))?;
        }
        sequence.end()
    }
}

/// One row's cells, as plain JSON scalars.
struct RowCells<'a>(&'a [Value]);

impl Serialize for RowCells<'_> {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeSeq;
        let mut cells = serializer.serialize_seq(Some(self.0.len()))?;
        for value in self.0 {
            cells.serialize_element(&Scalar(value))?;
        }
        cells.end()
    }
}

/// One value of a row, as a plain JSON scalar.
struct Scalar<'a>(&'a Value);

impl Serialize for Scalar<'_> {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self.0 {
            Value::Null => serializer.serialize_unit(),
            Value::Bool(value) => serializer.serialize_bool(*value),
            Value::U8(value) => serializer.serialize_u64(u64::from(*value)),
            Value::U16(value) => serializer.serialize_u64(u64::from(*value)),
            Value::U32(value) => serializer.serialize_u64(u64::from(*value)),
            Value::U64(value) => serializer.serialize_u64(*value),
            Value::I8(value) => serializer.serialize_i64(i64::from(*value)),
            Value::I16(value) => serializer.serialize_i64(i64::from(*value)),
            Value::I32(value) => serializer.serialize_i64(i64::from(*value)),
            Value::I64(value) => serializer.serialize_i64(*value),
            Value::F32(value) => serializer.serialize_f64(f64::from(*value)),
            Value::F64(value) => serializer.serialize_f64(*value),
            Value::Text(text) | Value::String(text) => serializer.serialize_str(text),
            // A value that is not a plain scalar keeps the tagged form, which
            // is correct and rare.
            other => other.serialize(serializer),
        }
    }
}

impl LimitedBody {
    fn new(limit: usize) -> LimitedBody {
        LimitedBody {
            bytes: Vec::new(),
            limit,
            exceeded: false,
        }
    }
}

impl Write for LimitedBody {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        if self.bytes.len().saturating_add(buffer.len()) > self.limit {
            self.exceeded = true;
            return Err(io::Error::other("the encoded response exceeds its limit"));
        }
        self.bytes.extend_from_slice(buffer);
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(crate) fn query_error(
    error: &SpydError,
    request_id: &str,
    query_id: Option<u64>,
) -> HttpResponse {
    let (status, code) = classify(error);
    if status >= 500 {
        tracing::error!(
            error = %error,
            query_id = query_id.unwrap_or_default(),
            "an HTTP statement failed"
        );
        return error_response(
            status,
            code,
            "the statement failed",
            Some(request_id),
            query_id,
        );
    }
    error_response(
        status,
        code,
        &bounded_error(&error.to_string()),
        Some(request_id),
        query_id,
    )
}

pub(crate) fn classify(error: &SpydError) -> (u16, &'static str) {
    match error {
        SpydError::Replication {
            outcome_unknown, ..
        } => (
            503,
            if *outcome_unknown {
                "commit_outcome_unknown"
            } else {
                "replication_unavailable"
            },
        ),
        SpydError::Security(SecurityError::AuthenticationFailed(_)) => {
            (401, "authentication_failed")
        }
        SpydError::Security(
            SecurityError::PermissionDenied { .. }
            | SecurityError::RlsPolicyDenied { .. }
            | SecurityError::TenantBoundaryViolation { .. },
        ) => (403, "permission_denied"),
        SpydError::Security(_) => (500, "internal_error"),
        SpydError::Query(QueryError::PermissionDenied(_)) => (403, "permission_denied"),
        SpydError::Query(QueryError::Cancelled) => (408, "cancelled"),
        SpydError::Query(QueryError::ResourceBudgetExceeded(_)) => (429, "resource_limited"),
        SpydError::Query(QueryError::SerializationConflict(_)) => (409, "serialization_conflict"),
        SpydError::Query(QueryError::PreparedStatementExpired) => (409, "statement_expired"),
        SpydError::Query(_) => (400, "query_error"),
        SpydError::Transaction(_) => (409, "transaction_conflict"),
        SpydError::Schema(_) => (400, "schema_error"),
        SpydError::Config(ConfigError::InsecureProduction(_)) => (500, "internal_error"),
        SpydError::Config(_) => (400, "invalid_configuration"),
        SpydError::InvalidArgument(_) => (400, "invalid_argument"),
        SpydError::Storage(StorageError::StoreIsReadOnly) => (400, "read_only"),
        SpydError::Storage(StorageError::OutOfDiskSpace { .. }) => (507, "insufficient_storage"),
        SpydError::Storage(StorageError::StoreLocked(_)) => (503, "store_locked"),
        SpydError::Corruption(_)
        | SpydError::Internal(_)
        | SpydError::Io(_)
        | SpydError::Storage(_) => (500, "internal_error"),
    }
}

struct Registration {
    cancellations: HttpCancellations,
    query_id: u64,
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.cancellations.lock().remove(&self.query_id);
    }
}

#[derive(Serialize)]
struct CancelResponse {
    query_id: u64,
    cancelled: bool,
}

fn cancel(
    path: &str,
    tenant: Option<u64>,
    session_user: &str,
    context: &HttpContext,
    request_id: &str,
) -> HttpResponse {
    let Some(query_id) = path
        .strip_prefix("/v1/cancel/")
        .and_then(|rest| rest.parse::<u64>().ok())
    else {
        return not_found(request_id);
    };
    let entry = context
        .cancellations
        .lock()
        .get(&query_id)
        .map(|running| (running.tenant, running.user.clone(), running.token.clone()));
    match entry {
        Some((query_tenant, query_user, token))
            if query_tenant == tenant && query_user == session_user =>
        {
            token.cancel();
            HttpResponse::json_value(
                200,
                &CancelResponse {
                    query_id,
                    cancelled: true,
                },
            )
        }
        _ => error_response(
            404,
            "not_found",
            "no running query has that identifier",
            Some(request_id),
            Some(query_id),
        ),
    }
}

#[derive(Serialize)]
struct CatalogResponse {
    schemas: Vec<String>,
    collections: Vec<CollectionResponse>,
    views: Vec<ViewResponse>,
    roles: Vec<RoleResponse>,
    policies: Vec<PolicyResponse>,
    rule_policies: Vec<RulePolicyResponse>,
    change_streams: Vec<String>,
    data_streams: Vec<String>,
    pipelines: Vec<String>,
    transforms: Vec<String>,
    stream_jobs: Vec<String>,
}

#[derive(Serialize)]
struct CollectionResponse {
    schema: String,
    name: String,
    schemaless: bool,
    fields: Vec<FieldResponse>,
    indexes: Vec<IndexResponse>,
    foreign_keys: Vec<ForeignKeyResponse>,
}

#[derive(Serialize)]
struct FieldResponse {
    name: String,
    data_type: String,
    nullable: bool,
    primary_key: bool,
    auto_increment: bool,
    encrypted: bool,
    default: Option<String>,
    layout: &'static str,
}

#[derive(Serialize)]
struct IndexResponse {
    name: String,
    fields: Vec<String>,
    unique: bool,
    kind: String,
    building: bool,
}

#[derive(Serialize)]
struct ForeignKeyResponse {
    name: String,
    fields: Vec<String>,
    parent: String,
    parent_fields: Vec<String>,
}

#[derive(Serialize)]
struct ViewResponse {
    schema: String,
    name: String,
    materialized: bool,
    source: String,
}

#[derive(Serialize)]
struct RoleResponse {
    name: String,
    rules: Vec<PrivilegeRuleResponse>,
}

#[derive(Serialize)]
struct PrivilegeRuleResponse {
    grant: bool,
    privileges: Vec<String>,
    fields: BTreeMap<String, Vec<String>>,
    object_kind: String,
    objects: Vec<String>,
}

#[derive(Serialize)]
struct MaskResponse {
    field: String,
    expression: String,
    roles: Vec<String>,
}

#[derive(Serialize)]
struct PolicyResponse {
    name: String,
    schema: String,
    collection: String,
    filter: Option<String>,
    deny: Option<String>,
    masks: Vec<MaskResponse>,
}

#[derive(Serialize)]
struct RulePolicyRuleResponse {
    condition: String,
    action: String,
}

#[derive(Serialize)]
struct RulePolicyResponse {
    name: String,
    rules: Vec<RulePolicyRuleResponse>,
    log: Option<String>,
}

/// The schema of every collection the session may select from.
///
/// This is the metadata source for drivers and the Web Studio. Security and
/// streaming metadata are populated only when the session holds the
/// management privilege.
fn catalog(database: &Arc<Database>, session: &Session, request_id: &str) -> HttpResponse {
    match catalog_response(database, session) {
        Ok(response) => HttpResponse::json_value(200, &response),
        Err(error) => query_error(&error, request_id, None),
    }
}

/// The catalog `session` may see, as the JSON document of `GET /v1/catalog`.
/// SpydWire's `Catalog` request and an embedded shell answer with the same
/// document, so every surface shows one privilege-filtered catalog.
pub fn catalog_document(database: &Database, session: &Session) -> Result<serde_json::Value> {
    let response = catalog_response(database, session)?;
    serde_json::to_value(&response).map_err(|error| {
        spyd_core::SpydError::Internal(format!("the catalog cannot be encoded: {error}"))
    })
}

fn catalog_response(database: &Database, session: &Session) -> Result<CatalogResponse> {
    database.synchronize_replication()?;
    let catalog = database.catalog();
    let visible = catalog.as_ref();
    let can_manage = spyd_query::security::authorize_manage(visible, session).is_ok();
    let schemas = visible.schemas().map(str::to_owned).collect();
    let collections = visible
        .collections()
        .filter(|collection| {
            spyd_query::security::may_select_collection(visible, session, collection)
        })
        .map(|collection| {
            let foreign_keys = collection
                .foreign_keys
                .iter()
                .filter_map(|fk| {
                    let local_fields: Vec<String> = fk
                        .fields
                        .iter()
                        .filter_map(|id| {
                            collection
                                .field_by_id(*id)
                                .filter(|field| {
                                    !field.dropped
                                        && spyd_query::security::may_select_collection_field(
                                            visible,
                                            session,
                                            collection,
                                            &field.name,
                                        )
                                })
                                .map(|field| field.name.clone())
                        })
                        .collect();
                    if local_fields.len() != fk.fields.len() {
                        return None;
                    }
                    let parent_coll = visible
                        .collections()
                        .find(|c| c.schema == fk.parent_schema && c.name == fk.parent)
                        .filter(|pc| {
                            spyd_query::security::may_select_collection(visible, session, pc)
                        })?;
                    let parent_fields: Vec<String> = fk
                        .parent_fields
                        .iter()
                        .filter_map(|id| {
                            parent_coll
                                .field_by_id(*id)
                                .filter(|field| {
                                    !field.dropped
                                        && spyd_query::security::may_select_collection_field(
                                            visible,
                                            session,
                                            parent_coll,
                                            &field.name,
                                        )
                                })
                                .map(|field| field.name.clone())
                        })
                        .collect();
                    if parent_fields.len() != fk.parent_fields.len() {
                        return None;
                    }
                    Some(ForeignKeyResponse {
                        name: fk.name.clone(),
                        fields: local_fields,
                        parent: fk.parent_display(),
                        parent_fields,
                    })
                })
                .collect();
            CollectionResponse {
                schema: collection.schema.clone(),
                name: collection.name.clone(),
                schemaless: collection.schemaless,
                fields: collection
                    .live_fields()
                    .filter(|field| {
                        spyd_query::security::may_select_collection_field(
                            visible,
                            session,
                            collection,
                            &field.name,
                        )
                    })
                    .map(|field| FieldResponse {
                        name: field.name.clone(),
                        data_type: format!("{:?}", field.data_type),
                        nullable: field.nullable,
                        primary_key: collection.is_key_field(field.id),
                        auto_increment: field.auto_increment,
                        encrypted: field.encrypted,
                        default: field.default.clone(),
                        layout: match field.layout {
                            spyd_query::catalog::Layout::Row => "row",
                            spyd_query::catalog::Layout::Column => "column",
                        },
                    })
                    .collect(),
                indexes: collection
                    .indexes
                    .iter()
                    .filter_map(|index| {
                        let fields: Vec<String> = index
                            .fields
                            .iter()
                            .filter_map(|id| {
                                collection
                                    .field_by_id(*id)
                                    .filter(|field| {
                                        !field.dropped
                                            && spyd_query::security::may_select_collection_field(
                                                visible,
                                                session,
                                                collection,
                                                &field.name,
                                            )
                                    })
                                    .map(|field| field.name.clone())
                            })
                            .collect();
                        if fields.len() != index.fields.len() {
                            return None;
                        }
                        Some(IndexResponse {
                            name: index.name.clone(),
                            fields,
                            unique: index.unique,
                            kind: index.kind.as_str().to_owned(),
                            building: index.building,
                        })
                    })
                    .collect(),
                foreign_keys,
            }
        })
        .collect();
    let views = visible
        .views()
        .filter(|view| spyd_query::security::may_select_view(visible, session, view))
        .map(|view| ViewResponse {
            schema: view.schema.clone(),
            name: view.name.clone(),
            materialized: view.materialized,
            source: view.source.clone(),
        })
        .collect();
    let (
        roles,
        policies,
        rule_policies,
        change_streams,
        data_streams,
        pipelines,
        transforms,
        stream_jobs,
    ) = if can_manage {
        let sec = visible.security();
        let roles = sec
            .roles
            .values()
            .map(|role| RoleResponse {
                name: role.name.clone(),
                rules: role
                    .rules
                    .iter()
                    .map(|rule| PrivilegeRuleResponse {
                        grant: rule.grant,
                        privileges: rule.privileges.clone(),
                        fields: rule.fields.clone(),
                        object_kind: rule.object_kind.clone(),
                        objects: rule.objects.clone(),
                    })
                    .collect(),
            })
            .collect();
        let policies = sec
            .policies
            .values()
            .map(|policy| PolicyResponse {
                name: policy.name.clone(),
                schema: policy.collection_schema.clone(),
                collection: policy.collection.clone(),
                filter: policy.filter.clone(),
                deny: policy.deny.clone(),
                masks: policy
                    .masks
                    .iter()
                    .map(|mask| MaskResponse {
                        field: mask.field.clone(),
                        expression: mask.expression.clone(),
                        roles: mask.roles.clone(),
                    })
                    .collect(),
            })
            .collect();
        let rule_policies = sec
            .rule_policies
            .values()
            .map(|rp| RulePolicyResponse {
                name: rp.name.clone(),
                rules: rp
                    .rules
                    .iter()
                    .map(|r| RulePolicyRuleResponse {
                        condition: r.condition.clone(),
                        action: r.action.clone(),
                    })
                    .collect(),
                log: rp.log.clone(),
            })
            .collect();
        (
            roles,
            policies,
            rule_policies,
            visible.change_streams().map(|s| s.display()).collect(),
            visible.data_streams().map(|s| s.display()).collect(),
            visible.pipelines().map(|p| p.display()).collect(),
            visible.transforms().map(|t| t.display()).collect(),
            visible.stream_jobs().map(|j| j.display()).collect(),
        )
    } else {
        (
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        )
    };
    Ok(CatalogResponse {
        schemas,
        collections,
        views,
        roles,
        policies,
        rule_policies,
        change_streams,
        data_streams,
        pipelines,
        transforms,
        stream_jobs,
    })
}

#[derive(Serialize)]
struct Health {
    status: &'static str,
    draining: bool,
    storage: &'static str,
    version: &'static str,
}

fn health(context: &HttpContext) -> HttpResponse {
    let draining = context.draining.load(Ordering::Acquire);
    let serviceable = context.database.is_serviceable();
    let (status, code) = if draining {
        ("draining", 503)
    } else if serviceable {
        ("ok", 200)
    } else {
        ("failed", 503)
    };
    HttpResponse::json_value(
        code,
        &Health {
            status,
            draining,
            storage: if serviceable { "ok" } else { "failed" },
            version: env!("CARGO_PKG_VERSION"),
        },
    )
}

fn preflight(request: &HttpRequest, context: &HttpContext, request_id: &str) -> HttpResponse {
    let Some(origin) = request.header("origin") else {
        return error_response(
            400,
            "invalid_request",
            "a preflight request needs an Origin header",
            Some(request_id),
            None,
        );
    };
    if !origin_allowed(context, origin) {
        return error_response(
            403,
            "origin_denied",
            "the origin is not allowed",
            Some(request_id),
            None,
        );
    }
    let method = request
        .header("access-control-request-method")
        .unwrap_or("GET");
    if !matches!(method, "GET" | "POST" | "PUT" | "DELETE" | "OPTIONS") {
        return method_not_allowed("GET, POST, PUT, DELETE, OPTIONS", request_id);
    }
    let response = HttpResponse::empty(204).with_header(
        "Access-Control-Allow-Origin",
        if allows_any_origin(context) {
            "*".to_owned()
        } else {
            origin.to_owned()
        },
    );
    response
        .with_header("Vary", "Origin")
        .with_header(
            "Access-Control-Allow-Methods",
            "GET, POST, PUT, DELETE, OPTIONS",
        )
        .with_header(
            "Access-Control-Allow-Headers",
            "authorization, content-type, x-request-id, x-spyd-database, x-spyd-cluster",
        )
        .with_header("Access-Control-Max-Age", "600")
}

fn origin_allowed(context: &HttpContext, origin: &str) -> bool {
    let configuration = context.configuration.read();
    configuration
        .http_cors_origins
        .iter()
        .any(|allowed| allowed == "*" || allowed.eq_ignore_ascii_case(origin))
}

fn allows_any_origin(context: &HttpContext) -> bool {
    context
        .configuration
        .read()
        .http_cors_origins
        .iter()
        .any(|origin| origin == "*")
}

fn apply_cors(
    response: HttpResponse,
    request: &HttpRequest,
    context: &HttpContext,
) -> HttpResponse {
    let Some(origin) = request.header("origin") else {
        return response;
    };
    if !origin_allowed(context, origin) {
        return response;
    }
    let allowed = if allows_any_origin(context) {
        "*".to_owned()
    } else {
        origin.to_owned()
    };
    response
        .with_header("Access-Control-Allow-Origin", allowed)
        .with_header("Vary", "Origin")
        .with_header(
            "Access-Control-Expose-Headers",
            "X-Spyd-Query-Id, X-Request-Id",
        )
}

pub(crate) fn is_json(content_type: Option<&str>) -> bool {
    let Some(value) = content_type else {
        return false;
    };
    value
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .eq_ignore_ascii_case("application/json")
}

fn valid_request_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_REQUEST_ID_BYTES
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

fn single_valued_header(name: &str) -> bool {
    [
        "host",
        "content-type",
        "authorization",
        "origin",
        "expect",
        "x-request-id",
        "x-spyd-cluster",
        "x-spyd-database",
        "x-spyd-security",
        "x-spyd-cluster-name",
    ]
    .iter()
    .any(|candidate| name.eq_ignore_ascii_case(candidate))
}

fn is_token_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric()
        || matches!(
            byte,
            b'!' | b'#'
                | b'$'
                | b'%'
                | b'&'
                | b'\''
                | b'*'
                | b'+'
                | b'-'
                | b'.'
                | b'^'
                | b'_'
                | b'`'
                | b'|'
                | b'~'
        )
}

fn next_request_id(context: &HttpContext) -> String {
    let counter = context.next_request.fetch_add(1, Ordering::Relaxed);
    format!("req-{:x}{:08x}", spyd_core::util::wall_clock_us(), counter)
}

pub(crate) struct HttpResponse {
    pub(crate) status: u16,
    content_type: &'static str,
    csp: &'static str,
    headers: Vec<(String, String)>,
    pub(crate) body: Vec<u8>,
    request_id: Option<String>,
    /// Set for a server-sent event stream: after the headers, the socket is
    /// handed to the stream hub instead of carrying a body.
    stream: Option<Box<Upgrade>>,
}

impl HttpResponse {
    /// An event stream of `kind`; the connection is handed to the hub.
    pub(crate) fn event_stream(
        kind: crate::stream_hub::StreamKind,
        permit: crate::stream_hub::StreamPermit,
    ) -> HttpResponse {
        let mut response = HttpResponse::json(200, Vec::new());
        response.content_type = "text/event-stream; charset=utf-8";
        response.stream = Some(Box::new(Upgrade::Stream(kind, permit)));
        response
            .with_header("Cache-Control", "no-cache")
            .with_header("X-Accel-Buffering", "no")
    }

    pub(crate) fn json(status: u16, body: Vec<u8>) -> HttpResponse {
        HttpResponse {
            status,
            content_type: "application/json; charset=utf-8",
            csp: JSON_CSP,
            headers: Vec::new(),
            body,
            request_id: None,
            stream: None,
        }
    }

    fn static_asset(
        status: u16,
        content_type: &'static str,
        csp: &'static str,
        body: Vec<u8>,
    ) -> HttpResponse {
        HttpResponse {
            status,
            content_type,
            csp,
            headers: Vec::new(),
            body,
            request_id: None,
            stream: None,
        }
    }

    fn html(status: u16, body: Vec<u8>) -> HttpResponse {
        HttpResponse::static_asset(status, "text/html; charset=utf-8", JSON_CSP, body)
    }

    pub(crate) fn json_value<T: Serialize>(status: u16, value: &T) -> HttpResponse {
        let body = serde_json::to_vec(value).unwrap_or_else(|_| {
            br#"{"error":{"code":"internal_error","message":"the response cannot be encoded"}}"#
                .to_vec()
        });
        HttpResponse::json(status, body)
    }

    fn empty(status: u16) -> HttpResponse {
        HttpResponse::json(status, Vec::new())
    }

    fn with_header(mut self, name: &str, value: impl Into<String>) -> HttpResponse {
        self.headers.push((name.to_owned(), value.into()));
        self
    }
}

#[derive(Serialize)]
struct ErrorEnvelope<'a> {
    error: ErrorDetail<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    request_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    query_id: Option<u64>,
}

#[derive(Serialize)]
struct ErrorDetail<'a> {
    code: &'a str,
    message: &'a str,
}

pub(crate) fn error_response(
    status: u16,
    code: &str,
    message: &str,
    request_id: Option<&str>,
    query_id: Option<u64>,
) -> HttpResponse {
    let message = bounded_error(message);
    let envelope = ErrorEnvelope {
        error: ErrorDetail {
            code,
            message: &message,
        },
        request_id,
        query_id,
    };
    let mut response = HttpResponse::json_value(status, &envelope);
    response.request_id = request_id.map(str::to_owned);
    if let Some(query_id) = query_id {
        response = response.with_header("X-Spyd-Query-Id", query_id.to_string());
    }
    if status == 401 {
        response = response.with_header("WWW-Authenticate", "Bearer realm=\"spyddb\"");
    }
    response
}

fn reject(status: u16, code: &str, message: &str) -> HttpResponse {
    error_response(status, code, message, None, None)
}

fn unauthorized(request_id: &str, message: &str) -> HttpResponse {
    error_response(
        401,
        "authentication_failed",
        message,
        Some(request_id),
        None,
    )
}

fn not_found(request_id: &str) -> HttpResponse {
    error_response(
        404,
        "not_found",
        "the route does not exist",
        Some(request_id),
        None,
    )
}

fn method_not_allowed(allow: &str, request_id: &str) -> HttpResponse {
    error_response(
        405,
        "method_not_allowed",
        "the method is not allowed on this route",
        Some(request_id),
        None,
    )
    .with_header("Allow", allow.to_owned())
}

fn reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        204 => "No Content",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        408 => "Request Timeout",
        409 => "Conflict",
        413 => "Payload Too Large",
        415 => "Unsupported Media Type",
        417 => "Expectation Failed",
        429 => "Too Many Requests",
        431 => "Request Header Fields Too Large",
        500 => "Internal Server Error",
        501 => "Not Implemented",
        503 => "Service Unavailable",
        505 => "HTTP Version Not Supported",
        507 => "Insufficient Storage",
        _ => "Unknown",
    }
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
            assert_eq!(status, 503);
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

    #[test]
    fn catalog_metadata_refuses_a_follower() {
        let (_dir, db, gate) = crate::test_replication::fixture();
        assert_eq!(
            super::catalog(
                &db,
                &spyd_query::security::Session::system(),
                "metadata-test"
            )
            .status,
            200
        );
        gate.leading
            .store(false, std::sync::atomic::Ordering::Release);
        assert_eq!(
            super::catalog(
                &db,
                &spyd_query::security::Session::system(),
                "metadata-test"
            )
            .status,
            503
        );
    }

    use super::*;
    use tempfile::TempDir;

    fn context(directory: &std::path::Path) -> HttpContext {
        let mut configuration = spyd_core::config::SpydConfig::default();
        configuration.storage.data_dir = directory.join("store");
        let database = Arc::new(Database::open(&configuration).unwrap());
        let databases = Arc::new(Databases::new("spyddb", Arc::clone(&database)));
        let databases_for_fleet = Arc::clone(&databases);
        HttpContext {
            database,
            databases,
            configuration: Arc::new(RwLock::new(ServerConfig::default())),
            draining: Arc::new(AtomicBool::new(false)),
            active: Arc::new(AtomicUsize::new(0)),
            metrics: Arc::new(Metrics::default()),
            otlp: None,
            otlp_sampler: Arc::new(crate::otlp_ingest::TailSampler::default()),
            cluster_lock: Arc::new(Mutex::new(())),
            alert_lock: Arc::new(Mutex::new(())),
            tenant_usage: Arc::new(Mutex::new(TenantUsageMap::default())),
            workload_usage: Arc::new(Mutex::new(WorkloadUsageMap::default())),
            auth_limiter: Arc::new(Mutex::new(AuthFailureLimiter::new(
                10,
                Duration::from_secs(60),
            ))),
            allowlist: Arc::new(crate::NetworkAllowlist::parse(&[]).unwrap()),
            identity: Arc::new(crate::identity::IdentityState::default()),
            cancellations: HttpCancellations::default(),
            connections: HttpConnections::default(),
            prepared: Arc::new(Mutex::new(PreparedCache::new())),
            next_query: Arc::new(AtomicU64::new(1)),
            next_request: AtomicU64::new(1),
            next_connection: AtomicU64::new(1),
            // Four workers, so a test that opens more statements than that
            // observes the pool rather than a pool wide enough to hide it.
            pool: spyd_query::pool::StatementPool::new(spyd_query::pool::PoolConfig::new(4, 64)),
            replication_mgr: Arc::new(crate::replication_api::ReplicationManager::default()),
            cluster_runtime: Arc::new(crate::cluster::ClusterRuntimeState::default()),
            security_sync: crate::security_sync::SecuritySync::new(Arc::new(
                crate::cluster::ClusterRuntimeState::default(),
            )),
            streams: crate::stream_hub::StreamHub::new(8),
            fleet: {
                let pool =
                    spyd_query::pool::StatementPool::new(spyd_query::pool::PoolConfig::new(1, 1));
                crate::fleet::FleetHub::new(
                    crate::fleet::LocalTelemetry::new(
                        Arc::clone(&databases_for_fleet),
                        Arc::new(Metrics::default()),
                        pool,
                        Arc::new(AtomicBool::new(false)),
                    ),
                    databases_for_fleet,
                    Arc::new(crate::cluster::ClusterRuntimeState::default()),
                )
            },
        }
    }

    #[test]
    fn a_query_can_be_cancelled_only_by_its_own_credential() {
        let directory = TempDir::new().unwrap();
        let context = context(directory.path());
        let token = CancellationToken::new();
        context.cancellations.lock().insert(
            7,
            RunningQuery {
                tenant: Some(1),
                user: "alice".to_owned(),
                token: token.clone(),
            },
        );
        let denied = cancel("/v1/cancel/7", Some(2), "bob", &context, "req-1");
        assert_eq!(denied.status, 404);
        assert!(!token.is_cancelled());
        let allowed = cancel("/v1/cancel/7", Some(1), "alice", &context, "req-2");
        assert_eq!(allowed.status, 200);
        assert!(token.is_cancelled());
        let body: serde_json::Value = serde_json::from_slice(&allowed.body).unwrap();
        assert_eq!(body["cancelled"], true);
    }

    #[test]
    fn a_request_id_is_only_echoed_when_it_is_safe() {
        assert!(valid_request_id("trace-123"));
        assert!(!valid_request_id(""));
        assert!(!valid_request_id("trace 123"));
        assert!(!valid_request_id("trace\r\nX-Injected: 1"));
    }

    #[test]
    fn shutdown_cancels_every_registered_statement() {
        let cancellations = HttpCancellations::default();
        let first = CancellationToken::new();
        let second = CancellationToken::new();
        cancellations.lock().insert(
            1,
            RunningQuery {
                tenant: None,
                user: "first".to_owned(),
                token: first.clone(),
            },
        );
        cancellations.lock().insert(
            2,
            RunningQuery {
                tenant: None,
                user: "second".to_owned(),
                token: second.clone(),
            },
        );
        cancel_all(&cancellations);
        assert!(first.is_cancelled());
        assert!(second.is_cancelled());
    }
}
