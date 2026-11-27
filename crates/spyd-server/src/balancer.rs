//! A load balancer for several SpydDB servers.
//!
//! # What it is
//!
//! A TCP proxy in front of a set of backends that speak SpydWire. A client
//! connects to the balancer, the balancer opens one connection to a backend it
//! chose, and from then on the two are joined byte for byte. Nothing above the
//! socket is interpreted, which matters: authentication, prepared statements,
//! transaction state and cancellation all belong to the connection, so a proxy
//! that rewrote frames would have to reimplement every one of them.
//!
//! # How a backend is chosen
//!
//! Least active connections, with a weight: the score of a backend is
//! `connections / weight`, and the lowest score wins. A backend with weight 2
//! takes twice as many connections as one with weight 1 at the same load, and a
//! backend that is busy stops being chosen without anyone having to say so.
//! Ties are broken by the order the configuration lists the backends, so a
//! distribution is reproducible rather than arbitrary.
//!
//! # When a backend is out
//!
//! A backend whose health check has failed takes no new connections. A health
//! check is a TCP connect to the backend's address: that is what `mode tcp`
//! HAProxy checks by default, and it answers the only question a byte proxy can
//! answer without authenticating as somebody. A connection that fails while it
//! is being opened is tried on the next backend rather than being handed to the
//! client, so a client never sees a backend that just died if another is up.
//!
//! A backend returns to rotation when a check succeeds again, and the balancer
//! does not need to be restarted.
//!
//! # What it is not
//!
//! It does not parse SpydWire, so it cannot route a *statement* to a replica by
//! reading it, count rows, or rewrite a query. It does not know that two
//! backends hold the same data; giving it a set is the operator saying so. That
//! is the honest boundary: a statement-aware router needs a protocol-aware
//! front end, which is a different component.

use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use parking_lot::Mutex;

use spyd_core::{SpydError, SpydResult};

/// One backend server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackendConfig {
    /// The name a report and a log line call it by.
    pub name: String,
    /// Where it accepts SpydWire connections, such as `127.0.0.1:5433`.
    pub address: String,
    /// How many connections it takes relative to the others. One is the
    /// ordinary value; two means twice as many at the same load.
    pub weight: u32,
}

impl BackendConfig {
    /// A backend called `name` at `address` with weight one.
    pub fn new(name: impl Into<String>, address: impl Into<String>) -> BackendConfig {
        BackendConfig {
            name: name.into(),
            address: address.into(),
            weight: 1,
        }
    }

    /// The same backend with a weight.
    pub fn with_weight(mut self, weight: u32) -> BackendConfig {
        self.weight = weight.max(1);
        self
    }
}

/// How a balancer is configured.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BalancerConfig {
    /// The address the balancer listens on.
    pub listen: String,
    /// The backends, in the order ties are broken by.
    pub backends: Vec<BackendConfig>,
    /// How long a client may wait for a backend connection to open.
    pub connect_timeout: Duration,
    /// How often a backend is checked. Zero turns checking off, which a test
    /// that starts no backends uses and a deployment does not.
    pub health_interval: Duration,
    /// The longest one copied buffer is, which bounds its memory.
    pub buffer_bytes: usize,
    /// Where `/metrics` is served, when it should be.
    ///
    /// A separate listener, because the proxy port carries SpydWire and a
    /// scraper speaking HTTP to it would be a malformed frame. `None` disables
    /// the endpoint.
    pub metrics_listen: Option<String>,
}

impl BalancerConfig {
    /// A balancer on `listen` over `backends`.
    pub fn new(listen: impl Into<String>, backends: Vec<BackendConfig>) -> BalancerConfig {
        BalancerConfig {
            listen: listen.into(),
            backends,
            connect_timeout: Duration::from_secs(5),
            health_interval: Duration::from_secs(2),
            buffer_bytes: 64 * 1024,
            metrics_listen: None,
        }
    }

    fn validate(&self) -> SpydResult<()> {
        if self.backends.is_empty() {
            return Err(SpydError::InvalidArgument(
                "a balancer needs at least one backend".to_owned(),
            ));
        }
        if self.buffer_bytes == 0 || self.buffer_bytes > 1024 * 1024 {
            return Err(SpydError::InvalidArgument(
                "a balancer buffer is 1..=1048576 bytes".to_owned(),
            ));
        }
        let mut names = std::collections::HashSet::new();
        for backend in &self.backends {
            if !names.insert(backend.name.as_str()) {
                return Err(SpydError::InvalidArgument(format!(
                    "two backends are called `{}`",
                    backend.name
                )));
            }
            if backend.weight == 0 {
                return Err(SpydError::InvalidArgument(format!(
                    "backend `{}` has a weight of zero, which would take no traffic",
                    backend.name
                )));
            }
        }
        Ok(())
    }
}

/// One backend, as the balancer sees it now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackendState {
    /// The configuration's name.
    pub name: String,
    /// Where it is.
    pub address: String,
    /// Its configured weight.
    pub weight: u32,
    /// Whether its last health check succeeded.
    pub healthy: bool,
    /// How many connections the balancer holds to it now.
    pub connections: u64,
    /// How many clients it has been chosen for since the balancer started.
    pub chosen: u64,
    /// Health checks that failed, since the balancer started.
    pub health_failures: u64,
}

/// A point-in-time view of the balancer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BalancerState {
    /// Where the balancer listens.
    pub address: SocketAddr,
    /// The backends, in configuration order.
    pub backends: Vec<BackendState>,
    /// Clients accepted since the balancer started.
    pub accepted: u64,
    /// Connections whose backend could not be reached.
    pub failed_connections: u64,
}

/// Where the tie-break rotation is.
///
/// Least-connections alone sends every *serial* client to the first backend: a
/// client that closes before the next opens leaves every backend at zero, so
/// every comparison is a tie. A rotation makes the next choice of equal scores
/// the one after the last, which is what `leastconn` in HAProxy does and what
/// makes a distribution a distribution rather than a preference.
#[derive(Default)]
pub(crate) struct Rotation {
    next: AtomicU64,
}

impl Rotation {
    /// The index to consider first among `count` backends.
    fn start(&self, count: usize) -> usize {
        if count == 0 {
            return 0;
        }
        (self.next.fetch_add(1, Ordering::Relaxed) % count as u64) as usize
    }
}

/// One backend's mutable counters.
struct Backend {
    config: BackendConfig,
    address: Mutex<Option<SocketAddr>>,
    healthy: AtomicBool,
    connections: AtomicU64,
    chosen: AtomicU64,
    health_failures: AtomicU64,
}

impl Backend {
    fn resolve(&self) -> Option<SocketAddr> {
        let mut cached = self.address.lock();
        if let Some(address) = *cached {
            return Some(address);
        }
        let resolved = self
            .config
            .address
            .to_socket_addrs()
            .ok()
            .and_then(|mut addresses| addresses.next())?;
        *cached = Some(resolved);
        Some(resolved)
    }
}

/// A running balancer. Dropping it stops the listener and every check.
pub struct BalancerHandle {
    address: SocketAddr,
    /// Where `/metrics` is served, when it is.
    metrics_address: Option<SocketAddr>,
    backends: Arc<Vec<Arc<Backend>>>,
    stopped: Arc<AtomicBool>,
    accepted: Arc<AtomicU64>,
    failed: Arc<AtomicU64>,
    accept: Option<std::thread::JoinHandle<()>>,
    health: Option<std::thread::JoinHandle<()>>,
    metrics: Option<std::thread::JoinHandle<()>>,
}

impl BalancerHandle {
    /// Where the balancer listens.
    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// Where `/metrics` is served, when the configuration asked for it.
    pub fn metrics_address(&self) -> Option<SocketAddr> {
        self.metrics_address
    }

    /// What it holds now.
    pub fn state(&self) -> BalancerState {
        BalancerState {
            address: self.address,
            accepted: self.accepted.load(Ordering::Relaxed),
            failed_connections: self.failed.load(Ordering::Relaxed),
            backends: self
                .backends
                .iter()
                .map(|backend| BackendState {
                    name: backend.config.name.clone(),
                    address: backend.config.address.clone(),
                    weight: backend.config.weight,
                    healthy: backend.healthy.load(Ordering::Acquire),
                    connections: backend.connections.load(Ordering::Relaxed),
                    chosen: backend.chosen.load(Ordering::Relaxed),
                    health_failures: backend.health_failures.load(Ordering::Relaxed),
                })
                .collect(),
        }
    }

    /// Stop accepting and let the running connections finish.
    pub fn shutdown(mut self) {
        self.stop();
    }

    fn stop(&mut self) {
        self.stopped.store(true, Ordering::Release);
        // A connect to the listener wakes the blocking accept so the thread can
        // see the flag rather than waiting for a client that never comes.
        let _ = TcpStream::connect_timeout(&self.address, Duration::from_millis(200));
        if let Some(thread) = self.accept.take() {
            let _ = thread.join();
        }
        if let Some(thread) = self.health.take() {
            let _ = thread.join();
        }
        if let Some(thread) = self.metrics.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for BalancerHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Start a balancer.
pub fn start(config: BalancerConfig) -> SpydResult<BalancerHandle> {
    config.validate()?;
    let listener = TcpListener::bind(&config.listen).map_err(|error| {
        SpydError::InvalidArgument(format!(
            "the balancer cannot bind `{}`: {error}",
            config.listen
        ))
    })?;
    listener.set_nonblocking(true).map_err(SpydError::Io)?;
    let address = listener.local_addr().map_err(SpydError::Io)?;
    let backends: Arc<Vec<Arc<Backend>>> = Arc::new(
        config
            .backends
            .iter()
            .map(|backend| {
                Arc::new(Backend {
                    config: backend.clone(),
                    address: Mutex::new(None),
                    // A backend is assumed up until a check says otherwise, so a
                    // balancer that starts with checking off still serves.
                    healthy: AtomicBool::new(true),
                    connections: AtomicU64::new(0),
                    chosen: AtomicU64::new(0),
                    health_failures: AtomicU64::new(0),
                })
            })
            .collect(),
    );
    let stopped = Arc::new(AtomicBool::new(false));
    let accepted = Arc::new(AtomicU64::new(0));
    let failed = Arc::new(AtomicU64::new(0));

    let accept = {
        let backends = Arc::clone(&backends);
        let stopped = Arc::clone(&stopped);
        let accepted = Arc::clone(&accepted);
        let failed = Arc::clone(&failed);
        let config = config.clone();
        std::thread::Builder::new()
            .name("spyddb-balancer-accept".to_owned())
            .spawn(move || {
                accept_loop(listener, backends, stopped, accepted, failed, config);
            })
            .map_err(|error| {
                SpydError::Internal(format!("the balancer acceptor cannot start: {error}"))
            })?
    };
    let health = if config.health_interval.is_zero() {
        None
    } else {
        let backends = Arc::clone(&backends);
        let stopped = Arc::clone(&stopped);
        let interval = config.health_interval;
        Some(
            std::thread::Builder::new()
                .name("spyddb-balancer-health".to_owned())
                .spawn(move || {
                    while !stopped.load(Ordering::Acquire) {
                        std::thread::sleep(interval);
                        if stopped.load(Ordering::Acquire) {
                            break;
                        }
                        for backend in backends.iter() {
                            check(backend);
                        }
                    }
                })
                .map_err(|error| {
                    SpydError::Internal(format!("the balancer health thread cannot start: {error}"))
                })?,
        )
    };
    // The metrics listener is its own thread, so a scraper that stalls cannot
    // delay a client. It is bound before the handle is returned, so a caller
    // that starts a balancer with a metrics address knows the port is open.
    let metrics = match &config.metrics_listen {
        None => None,
        Some(listen) => {
            let listener = TcpListener::bind(listen).map_err(|error| {
                SpydError::InvalidArgument(format!(
                    "the balancer metrics cannot bind `{listen}`: {error}"
                ))
            })?;
            listener.set_nonblocking(true).map_err(SpydError::Io)?;
            let metrics_address = listener.local_addr().map_err(SpydError::Io)?;
            let backends = Arc::clone(&backends);
            let stopped = Arc::clone(&stopped);
            let accepted = Arc::clone(&accepted);
            let failed = Arc::clone(&failed);
            let thread = std::thread::Builder::new()
                .name("spyddb-balancer-metrics".to_owned())
                .spawn(move || {
                    metrics_loop(listener, backends, stopped, accepted, failed, address);
                })
                .map_err(|error| {
                    SpydError::Internal(format!(
                        "the balancer metrics thread cannot start: {error}"
                    ))
                })?;
            Some((metrics_address, thread))
        }
    };
    let metrics_address = metrics.as_ref().map(|(address, _)| *address);
    let metrics_thread = metrics.map(|(_, thread)| thread);
    Ok(BalancerHandle {
        address,
        metrics_address,
        backends,
        stopped,
        accepted,
        failed,
        accept: Some(accept),
        health,
        metrics: metrics_thread,
    })
}

/// Answer `/metrics` from the balancer's own counters.
///
/// A minimal HTTP/1.1 responder rather than a web framework: one route, one
/// method, and a body that is generated per request so a scrape sees the state
/// at the moment it asked rather than at the moment the thread started.
fn metrics_loop(
    listener: TcpListener,
    backends: Arc<Vec<Arc<Backend>>>,
    stopped: Arc<AtomicBool>,
    accepted: Arc<AtomicU64>,
    failed: Arc<AtomicU64>,
    address: SocketAddr,
) {
    use std::io::{Read, Write};

    while !stopped.load(Ordering::Acquire) {
        let (mut stream, _) = match listener.accept() {
            Ok(pair) => pair,
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(20));
                continue;
            }
            Err(_) => break,
        };
        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
        // Read the request head; the route is the first line's path.
        let mut request = [0u8; 2048];
        let read = stream.read(&mut request).unwrap_or(0);
        let head = String::from_utf8_lossy(&request[..read]);
        let path = head
            .lines()
            .next()
            .and_then(|line| line.split_whitespace().nth(1))
            .unwrap_or("/");
        let (status, content_type, body) = match path {
            "/metrics" => {
                let state = BalancerState {
                    address,
                    backends: backends
                        .iter()
                        .map(|backend| BackendState {
                            name: backend.config.name.clone(),
                            address: backend.config.address.clone(),
                            weight: backend.config.weight,
                            healthy: backend.healthy.load(Ordering::Acquire),
                            connections: backend.connections.load(Ordering::Relaxed),
                            chosen: backend.chosen.load(Ordering::Relaxed),
                            health_failures: backend.health_failures.load(Ordering::Relaxed),
                        })
                        .collect(),
                    accepted: accepted.load(Ordering::Relaxed),
                    failed_connections: failed.load(Ordering::Relaxed),
                };
                (
                    "200 OK",
                    "text/plain; version=0.0.4",
                    crate::metrics::balancer_exposition(&state),
                )
            }
            "/healthz" => ("200 OK", "text/plain", "ok\n".to_owned()),
            _ => ("404 Not Found", "text/plain", "not found\n".to_owned()),
        };
        let response = format!(
            "HTTP/1.1 {status}\r\ncontent-type: {content_type}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = stream.write_all(response.as_bytes());
        let _ = stream.flush();
    }
}

/// One health check: a TCP connect, which is the question a byte proxy can ask.
fn check(backend: &Backend) {
    let Some(address) = backend.resolve() else {
        backend.healthy.store(false, Ordering::Release);
        backend.health_failures.fetch_add(1, Ordering::Relaxed);
        return;
    };
    match TcpStream::connect_timeout(&address, Duration::from_secs(2)) {
        Ok(stream) => {
            let _ = stream.shutdown(Shutdown::Both);
            backend.healthy.store(true, Ordering::Release);
        }
        Err(_) => {
            backend.healthy.store(false, Ordering::Release);
            backend.health_failures.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// Choose the backend with the lowest `connections / weight` among the healthy.
///
/// `skip` names backends that have already failed this connection attempt, so a
/// client is not sent twice to one that is down.
fn choose(backends: &[Arc<Backend>], skip: &[usize], rotation: &Rotation) -> Option<usize> {
    let mut best: Option<(usize, f64)> = None;
    let start = rotation.start(backends.len());
    // Walk from the rotation's position so a tie advances, then wrap.
    for step in 0..backends.len() {
        let index = (start + step) % backends.len();
        let backend = &backends[index];
        if skip.contains(&index) || !backend.healthy.load(Ordering::Acquire) {
            continue;
        }
        let weight = f64::from(backend.config.weight.max(1));
        let score = backend.connections.load(Ordering::Relaxed) as f64 / weight;
        // A strict `<` keeps the first of equal scores, which is now the one
        // after the last choice rather than the first configured.
        if best.is_none_or(|(_, current)| score < current) {
            best = Some((index, score));
        }
    }
    best.map(|(index, _)| index)
}

fn accept_loop(
    listener: TcpListener,
    backends: Arc<Vec<Arc<Backend>>>,
    stopped: Arc<AtomicBool>,
    accepted: Arc<AtomicU64>,
    failed: Arc<AtomicU64>,
    config: BalancerConfig,
) {
    let rotation = Arc::new(Rotation::default());
    while !stopped.load(Ordering::Acquire) {
        match listener.accept() {
            Ok((client, _peer)) => {
                accepted.fetch_add(1, Ordering::Relaxed);
                let backends = Arc::clone(&backends);
                let failed = Arc::clone(&failed);
                let config = config.clone();
                let rotation = Arc::clone(&rotation);
                let _ = std::thread::Builder::new()
                    .name("spyddb-balancer-connection".to_owned())
                    .spawn(move || {
                        let _ = serve(client, &backends, &failed, &config, &rotation);
                    });
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(2));
            }
            Err(_) => break,
        }
    }
}

/// Open a backend and join the two sockets until both close.
fn serve(
    client: TcpStream,
    backends: &[Arc<Backend>],
    failed: &AtomicU64,
    config: &BalancerConfig,
    rotation: &Rotation,
) -> io::Result<()> {
    let mut skip: Vec<usize> = Vec::new();
    let mut upstream = None;
    // A backend that cannot be reached is tried in the order the balancer would
    // have chosen, so one dead server costs a connect rather than the client's
    // whole attempt.
    let mut chosen: Option<Arc<Backend>> = None;
    while skip.len() < backends.len() {
        let Some(index) = choose(backends, &skip, rotation) else {
            break;
        };
        let backend = &backends[index];
        let Some(address) = backend.resolve() else {
            skip.push(index);
            continue;
        };
        match TcpStream::connect_timeout(&address, config.connect_timeout) {
            Ok(stream) => {
                backend.connections.fetch_add(1, Ordering::Relaxed);
                backend.chosen.fetch_add(1, Ordering::Relaxed);
                upstream = Some(stream);
                chosen = Some(Arc::clone(backend));
                break;
            }
            Err(_) => {
                backend.healthy.store(false, Ordering::Release);
                backend.health_failures.fetch_add(1, Ordering::Relaxed);
                skip.push(index);
            }
        }
    }
    let Some(upstream) = upstream else {
        failed.fetch_add(1, Ordering::Relaxed);
        let _ = client.shutdown(Shutdown::Both);
        return Ok(());
    };
    let _ = client.set_nodelay(true);
    let _ = upstream.set_nodelay(true);
    let result = join(client, upstream, config.buffer_bytes);
    if let Some(backend) = chosen {
        backend.connections.fetch_sub(1, Ordering::Relaxed);
    }
    result
}

/// Copy bytes both ways until both directions are closed.
///
/// Two threads rather than one: a client that is waiting for a reply holds the
/// reply's direction open, and a copy loop that alternated would deadlock as soon
/// as either side stopped writing. Each thread halves the socket when its
/// direction ends, so the other side reads end-of-stream and finishes too.
fn join(client: TcpStream, upstream: TcpStream, buffer_bytes: usize) -> io::Result<()> {
    let mut client_read = client.try_clone()?;
    let mut upstream_write = upstream.try_clone()?;
    let mut upstream_read = upstream.try_clone()?;
    let mut client_write = client.try_clone()?;
    let up = std::thread::Builder::new()
        .name("spyddb-balancer-up".to_owned())
        .spawn(move || {
            let copied = copy(&mut client_read, &mut upstream_write, buffer_bytes);
            let _ = upstream_write.shutdown(Shutdown::Write);
            copied
        })
        .map_err(|error| io::Error::other(error.to_string()))?;
    let copied = copy(&mut upstream_read, &mut client_write, buffer_bytes);
    let _ = client_write.shutdown(Shutdown::Write);
    let _ = up.join();
    copied.map(|_| ())
}

fn copy(from: &mut TcpStream, to: &mut TcpStream, buffer_bytes: usize) -> io::Result<u64> {
    let mut buffer = vec![0u8; buffer_bytes];
    let mut total = 0u64;
    loop {
        let read = match from.read(&mut buffer) {
            Ok(0) => return Ok(total),
            Ok(read) => read,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            // `WouldBlock` is not the end of the direction: it means the socket
            // is not ready yet. A socket reaches this proxy in that state
            // without anyone asking for it — on Windows `connect_timeout`
            // performs a non-blocking connect, and if the socket comes back
            // non-blocking then every read until data arrives answers
            // `WouldBlock`. Returning here closed the direction, and the client
            // saw an answer cut short instead of the one being prepared.
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                std::thread::sleep(std::time::Duration::from_millis(1));
                continue;
            }
            Err(error) => return Err(error),
        };
        to.write_all(&buffer[..read])?;
        total += read as u64;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn backend(name: &str, weight: u32) -> Arc<Backend> {
        Arc::new(Backend {
            config: BackendConfig::new(name, "127.0.0.1:1").with_weight(weight),
            address: Mutex::new(None),
            healthy: AtomicBool::new(true),
            connections: AtomicU64::new(0),
            chosen: AtomicU64::new(0),
            health_failures: AtomicU64::new(0),
        })
    }

    #[test]
    fn the_idlest_backend_is_chosen() {
        let a = backend("a", 1);
        let b = backend("b", 1);
        a.connections.store(3, Ordering::Relaxed);
        b.connections.store(1, Ordering::Relaxed);
        let backends = vec![Arc::clone(&a), Arc::clone(&b)];
        assert_eq!(
            choose(&backends, &[], &Rotation::default()),
            Some(1),
            "the less busy one"
        );
    }

    #[test]
    fn a_weighted_backend_takes_more_at_the_same_load() {
        let heavy = backend("heavy", 4);
        let light = backend("light", 1);
        // The score is connections / weight. With both at one connection the
        // heavy one scores 0.25 and the light one 1.0, so the heavy one keeps
        // being chosen while it is behind: one, two, three, four connections.
        heavy.connections.store(1, Ordering::Relaxed);
        light.connections.store(1, Ordering::Relaxed);
        let backends = vec![Arc::clone(&heavy), Arc::clone(&light)];
        let mut held = 1u64;
        for _ in 0..3 {
            assert_eq!(
                choose(&backends, &[], &Rotation::default()),
                Some(0),
                "the weighted one first"
            );
            held += 1;
            heavy.connections.store(held, Ordering::Relaxed);
        }
        // At four against one, the scores are level at 1.0 and the
        // configuration's order breaks the tie.
        assert_eq!(heavy.connections.load(Ordering::Relaxed), 4);
        assert_eq!(
            choose(&backends, &[], &Rotation::default()),
            Some(0),
            "a tie keeps the first"
        );
        // One more on the heavy backend and the light one is genuinely idle by
        // comparison, so it is chosen.
        heavy.connections.store(5, Ordering::Relaxed);
        assert_eq!(
            choose(&backends, &[], &Rotation::default()),
            Some(1),
            "the light one catches up"
        );
    }

    #[test]
    fn an_unhealthy_backend_is_skipped_until_it_returns() {
        let a = backend("a", 1);
        let b = backend("b", 1);
        a.healthy.store(false, Ordering::Release);
        let backends = vec![Arc::clone(&a), Arc::clone(&b)];
        assert_eq!(
            choose(&backends, &[], &Rotation::default()),
            Some(1),
            "the healthy one"
        );
        a.healthy.store(true, Ordering::Release);
        assert_eq!(
            choose(&backends, &[], &Rotation::default()),
            Some(0),
            "the first when both are level"
        );
        b.healthy.store(false, Ordering::Release);
        a.healthy.store(false, Ordering::Release);
        assert_eq!(
            choose(&backends, &[], &Rotation::default()),
            None,
            "nothing when all are down"
        );
    }

    #[test]
    fn a_backend_that_already_failed_this_attempt_is_skipped() {
        let a = backend("a", 1);
        let b = backend("b", 1);
        let backends = vec![Arc::clone(&a), Arc::clone(&b)];
        assert_eq!(choose(&backends, &[], &Rotation::default()), Some(0));
        assert_eq!(
            choose(&backends, &[0], &Rotation::default()),
            Some(1),
            "the second attempt"
        );
        assert_eq!(
            choose(&backends, &[0, 1], &Rotation::default()),
            None,
            "no fourth attempt"
        );
    }

    #[test]
    fn a_tie_rotates_rather_than_always_taking_the_first() {
        // The failure this fixes: a client that closes before the next opens
        // leaves every backend at zero, so every comparison is a tie and every
        // client went to the first backend. Four serial connections must reach
        // both.
        let a = backend("a", 1);
        let b = backend("b", 1);
        let backends = vec![Arc::clone(&a), Arc::clone(&b)];
        let rotation = Rotation::default();
        let mut chosen = Vec::new();
        for _ in 0..4 {
            chosen.push(choose(&backends, &[], &rotation).unwrap());
        }
        assert_eq!(chosen, vec![0, 1, 0, 1], "a tie alternates");
        // A backend that is genuinely busier still loses: a tie is a tie.
        a.connections.store(2, Ordering::Relaxed);
        let rotation = Rotation::default();
        for _ in 0..3 {
            assert_eq!(
                choose(&backends, &[], &rotation),
                Some(1),
                "the busier backend is not chosen on a rotation"
            );
        }
    }

    #[test]
    fn a_configuration_that_cannot_work_is_refused_by_name() {
        let empty = BalancerConfig::new("127.0.0.1:0", Vec::new());
        assert!(empty.validate().is_err(), "a balancer needs a backend");
        let duplicate = BalancerConfig::new(
            "127.0.0.1:0",
            vec![
                BackendConfig::new("a", "127.0.0.1:1"),
                BackendConfig::new("a", "127.0.0.1:2"),
            ],
        );
        let error = duplicate.validate().unwrap_err();
        assert!(error.to_string().contains("two backends"), "{error}");
        let zero = BalancerConfig::new(
            "127.0.0.1:0",
            vec![BackendConfig::new("a", "127.0.0.1:1").with_weight(0)],
        );
        // `with_weight` floors at one, so a zero weight is constructed directly.
        let mut zero = zero;
        zero.backends[0].weight = 0;
        let error = zero.validate().unwrap_err();
        assert!(error.to_string().contains("weight of zero"), "{error}");
    }

    /// A socket that is momentarily not ready must not be treated as finished.
    ///
    /// `copy` returns on `Ok(0)`, which means the peer closed. Any other error
    /// it returns ends the direction just the same, because the caller shuts the
    /// other half down afterwards. `WouldBlock` is not an error in that sense —
    /// it means "ask again" — and a socket can be non-blocking for reasons the
    /// proxy does not control: on Windows `connect_timeout` performs a
    /// non-blocking connect, and Wine does not always put the socket back.
    #[test]
    fn a_momentarily_unready_socket_is_not_mistaken_for_a_closed_one() {
        use std::io::{Read, Write};
        use std::net::{TcpListener, TcpStream};

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let peer = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            socket.write_all(b"late").unwrap();
            // Hold the connection open so the reader sees WouldBlock, not EOF.
            std::thread::sleep(Duration::from_millis(300));
            drop(socket);
        });

        let mut from = TcpStream::connect(address).unwrap();
        from.set_nonblocking(true).unwrap();
        let sink_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let sink_address = sink_listener.local_addr().unwrap();
        let sink = std::thread::spawn(move || {
            let (socket, _) = sink_listener.accept().unwrap();
            let mut read = socket;
            let mut bytes = Vec::new();
            read.read_to_end(&mut bytes).unwrap();
            bytes
        });
        let mut to = TcpStream::connect(sink_address).unwrap();

        let copied = copy(&mut from, &mut to, 64);
        assert!(
            copied.is_ok(),
            "a not-yet-ready socket ended the direction: {copied:?}"
        );
        assert_eq!(copied.unwrap(), 4, "the four bytes that did arrive");
        drop(to);
        assert_eq!(sink.join().unwrap(), b"late");
        peer.join().unwrap();
    }

    /// `join` is the whole of the proxy: a byte written to one side has to
    /// arrive at the other, and closing one direction has to close it and not
    /// the connection. Every integration test of the balancer crosses this
    /// function, but none of them ran on Windows, so a platform where the
    /// half-close behaves differently had no test that would say so.
    #[test]
    fn bytes_cross_the_proxy_and_a_half_close_is_forwarded() {
        use std::io::{Read, Write};
        use std::net::{TcpListener, TcpStream};

        // An "upstream" that answers every line it is given with a line.
        let upstream_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let upstream_address = upstream_listener.local_addr().unwrap();
        let echo = std::thread::spawn(move || {
            let (mut socket, _) = upstream_listener.accept().unwrap();
            let mut read = socket.try_clone().unwrap();
            let mut line = Vec::new();
            loop {
                let mut byte = [0u8; 1];
                match read.read(&mut byte) {
                    Ok(0) => break,
                    Ok(_) if byte[0] == b'\n' => {
                        socket.write_all(&line).unwrap();
                        socket.write_all(b"\n").unwrap();
                        line.clear();
                    }
                    Ok(_) => line.push(byte[0]),
                    Err(_) => break,
                }
            }
        });

        // A "client" side that the proxy joins to.
        let proxy_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let proxy_address = proxy_listener.local_addr().unwrap();
        let proxy = std::thread::spawn(move || {
            let (client, _) = proxy_listener.accept().unwrap();
            // `connect_timeout`, not `connect`: it is what `serve` uses, and on
            // Windows it drives the socket through a non-blocking connect and
            // back. If that transition left the socket unusable for the copy
            // loops, a test that used plain `connect` would never see it.
            let upstream =
                TcpStream::connect_timeout(&upstream_address, Duration::from_secs(5)).unwrap();
            join(client, upstream, 4096).unwrap();
        });

        let mut client = TcpStream::connect(proxy_address).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        client.write_all(b"hello\n").unwrap();
        let mut answer = [0u8; 6];
        client.read_exact(&mut answer).unwrap();
        assert_eq!(&answer, b"hello\n", "the answer did not cross the proxy");

        // Shutting the write half down ends the upstream's read loop, which
        // ends the proxy: without the half-close being forwarded this hangs.
        client.shutdown(Shutdown::Write).unwrap();
        let mut rest = Vec::new();
        client.read_to_end(&mut rest).unwrap();
        assert!(rest.is_empty(), "{rest:?}");
        echo.join().unwrap();
        proxy.join().unwrap();
    }
}
