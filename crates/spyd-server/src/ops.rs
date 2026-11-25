//! Loopback-only health and metrics HTTP endpoints.
//!
//! The endpoint speaks only HTTP/1.1 `GET` and closes every connection after
//! one response. It is not a query surface: `/healthz`, `/readyz`, and
//! `/metrics` are the complete route table. Readiness turns false as soon as
//! the server begins draining, while liveness and metrics remain available
//! until the listener is stopped.

use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use spyd_core::{SpydError, SpydResult as Result};

use crate::metrics::Metrics;

/// What an autoscaler reads to decide whether this process can take more work.
///
/// This is not a metrics scrape: a scrape is a time series, and a decision to
/// add a process needs three numbers now. `in_flight` is the connections doing
/// work, `limit` is how many the configuration allows, and `suspended` is how
/// many databases the lifecycle has parked — a scaler that sees every process
/// idle at once knows the workload is quiet rather than that every process is
/// broken.
#[derive(Clone)]
pub(crate) struct Capacity {
    pub(crate) in_flight: Arc<std::sync::atomic::AtomicUsize>,
    pub(crate) limit: usize,
    pub(crate) databases: Arc<crate::Databases>,
    /// The statement pool, so a probe can see whether the machine is saturated
    /// by statements rather than by connections. The two are different
    /// reasons to grow, and a deployment that grew connections because its
    /// statements were queued would add connections that queue too.
    pub(crate) pool: Arc<spyd_query::pool::StatementPool>,
}

impl Capacity {
    /// The report, as `key=value` lines so a probe reads it without a parser.
    pub(crate) fn report(&self) -> String {
        let in_flight = self.in_flight.load(Ordering::Acquire);
        let limit = self.limit.max(1);
        let lifecycles = self.databases.lifecycles();
        let suspended = lifecycles
            .iter()
            .filter(|lifecycle| {
                lifecycle.state() == crate::lifecycle::LifecycleState::Suspended
            })
            .count();
        let pool = self.pool.snapshot();
        let workers = pool.workers.max(1);
        format!(
            "in_flight={in_flight}\nlimit={limit}\nutilisation={:.3}\ndatabases={}\n\
             suspended={suspended}\n\
             statements_running={}\nstatements_waiting={}\nstatement_workers={workers}\n\
             statement_saturation={:.3}\n\
             statements_refused_queue_full={}\nstatements_refused_timeout={}\n\
             statements_refused_cancelled={}\n",
            in_flight as f64 / limit as f64,
            lifecycles.len(),
            pool.running,
            pool.waiting,
            pool.running as f64 / workers as f64,
            pool.refused_queue_full_total,
            pool.refused_timeout_total,
            pool.refused_cancelled_total,
        )
    }
}

const MAX_REQUEST_BYTES: usize = 8 * 1024;

pub(crate) fn start(
    address: &str,
    metrics: Arc<Metrics>,
    draining: Arc<AtomicBool>,
    running: Arc<AtomicBool>,
    capacity: Capacity,
    follower: Option<spyd_query::FollowerMonitor>,
) -> Result<(SocketAddr, JoinHandle<()>)> {
    let address = address
        .to_socket_addrs()
        .map_err(|error| {
            SpydError::InvalidArgument(format!("the metrics address is invalid: {error}"))
        })?
        .next()
        .ok_or_else(|| {
            SpydError::InvalidArgument("the metrics address resolves to nothing".to_owned())
        })?;
    if !address.ip().is_loopback() {
        return Err(SpydError::InvalidArgument(
            "the metrics endpoint must bind to a loopback address".to_owned(),
        ));
    }
    let listener = TcpListener::bind(address).map_err(SpydError::Io)?;
    listener.set_nonblocking(true).map_err(SpydError::Io)?;
    let address = listener.local_addr().map_err(SpydError::Io)?;
    let thread = thread::Builder::new()
        .name("spydwire-metrics".to_owned())
        .spawn(move || accept_loop(listener, metrics, draining, running, capacity, follower))
        .map_err(|error| {
            SpydError::Internal(format!("the metrics listener cannot start: {error}"))
        })?;
    Ok((address, thread))
}

fn accept_loop(
    listener: TcpListener,
    metrics: Arc<Metrics>,
    draining: Arc<AtomicBool>,
    running: Arc<AtomicBool>,
    capacity: Capacity,
    follower: Option<spyd_query::FollowerMonitor>,
) {
    while running.load(Ordering::Acquire) {
        match listener.accept() {
            Ok((stream, _)) => {
                let _ = serve(stream, &metrics, &draining, &capacity, follower.as_ref());
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(5));
            }
            Err(_) => break,
        }
    }
}

fn serve(
    mut stream: TcpStream,
    metrics: &Metrics,
    draining: &AtomicBool,
    capacity: &Capacity,
    follower: Option<&spyd_query::FollowerMonitor>,
) -> io::Result<()> {
    stream.set_nonblocking(false)?;
    stream.set_read_timeout(Some(Duration::from_secs(2)))?;
    stream.set_write_timeout(Some(Duration::from_secs(2)))?;
    let mut request = Vec::new();
    let mut buffer = [0u8; 1024];
    loop {
        let read = stream.read(&mut buffer)?;
        if read == 0 {
            return Ok(());
        }
        request.extend_from_slice(&buffer[..read]);
        if request.len() > MAX_REQUEST_BYTES {
            return respond(
                &mut stream,
                431,
                "Request Header Fields Too Large",
                "request too large",
            );
        }
        if request.windows(4).any(|window| window == b"\r\n\r\n") {
            break;
        }
    }
    let request = String::from_utf8_lossy(&request);
    let mut line = request
        .lines()
        .next()
        .unwrap_or_default()
        .split_whitespace();
    let method = line.next().unwrap_or_default();
    let path = line.next().unwrap_or_default();
    if method != "GET" {
        return respond(&mut stream, 405, "Method Not Allowed", "GET only");
    }
    match path {
        "/healthz" => respond(&mut stream, 200, "OK", "ok\n"),
        "/readyz" if draining.load(Ordering::Acquire) => {
            respond(&mut stream, 503, "Service Unavailable", "draining\n")
        }
        "/readyz" => respond(&mut stream, 200, "OK", "ready\n"),
        "/metrics" => {
            let mut body = metrics.exposition();
            if let Some(monitor) = follower {
                body.push_str(&crate::metrics::format_follower_metrics(&monitor.status()));
            }
            respond(&mut stream, 200, "OK", &body)
        }
        // What an autoscaler or a load balancer reads: how much of this
        // process is in use. A deployment that grows by running more of them
        // decides from this rather than from a guess at the query load.
        "/capacity" => respond(&mut stream, 200, "OK", &capacity.report()),
        _ => respond(&mut stream, 404, "Not Found", "not found\n"),
    }
}

fn respond(stream: &mut TcpStream, status: u16, reason: &str, body: &str) -> io::Result<()> {
    let response = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: text/plain; version=0.0.4; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(response.as_bytes())?;
    stream.flush()
}
