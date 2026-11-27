//! Reverse-dial fleet telemetry, for clusters a hub cannot reach.
//!
//! A cluster in a network with no inbound path (behind NAT, outbound-only
//! firewalls) dials the hub instead: it opens `GET /v1/cluster/fleet/publish`
//! with its own credential and the link name it publishes as, and after the
//! hub answers `200` it writes the same `telemetry` events a hub would read
//! from it, one every two seconds, on that one connection.
//!
//! The hub accepts the stream only when the authenticated identity is the
//! `inbound_user` configured on that link: a publisher cannot claim to be
//! another cluster. The hub hands the socket to its shared async fleet
//! runtime, so publishers never hold HTTP workers or per-publisher OS threads.

use std::io::{BufRead, BufReader, Cursor, Read, Write};
use std::net::IpAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use rustls::pki_types::ServerName;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::cluster::ClusterRuntimeState;
use crate::fleet::LocalTelemetry;
use crate::outbound::{AddressPolicy, OutboundEndpoint, OutboundOptions, OutboundTls};

/// `fleet_publish` in the server configuration.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FleetPublishConfig {
    /// The hub's HTTP(S) address, such as `https://hub.example:8443`.
    pub hub_url: String,
    /// This cluster's credential on the hub (its user must be the link's
    /// `inbound_user`).
    pub token: String,
    /// The link name this cluster publishes as on the hub.
    pub name: String,
    /// A private CA that signs the hub's certificate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca_cert_pem: Option<String>,
    /// SHA-256 of the hub's leaf certificate, 64 hex characters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub certificate_pin: Option<String>,
}

impl std::fmt::Debug for FleetPublishConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("FleetPublishConfig")
            .field("hub_url", &self.hub_url)
            .field("token", &"<redacted>")
            .field("name", &self.name)
            .field("certificate_pin", &self.certificate_pin)
            .finish_non_exhaustive()
    }
}

impl FleetPublishConfig {
    pub(crate) fn validate(&self) -> Result<(), String> {
        let endpoint = OutboundEndpoint::parse(&self.hub_url)
            .map_err(|e| format!("fleet_publish.hub_url: {e}"))?;
        if !endpoint.secure {
            let loopback = endpoint.host.eq_ignore_ascii_case("localhost")
                || endpoint
                    .host
                    .parse::<IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback());
            if !loopback {
                return Err(format!(
                    "fleet_publish.hub_url `{}` is plaintext; publishing a bearer token to another host must use https://",
                    self.hub_url
                ));
            }
        }
        if self.token.is_empty() || self.token.contains(|c: char| c.is_control() || c == ' ') {
            return Err("fleet_publish.token must be a printable token without spaces".to_owned());
        }
        if self.name.is_empty()
            || self.name.len() > 128
            || self.name.eq_ignore_ascii_case("local")
            || !self
                .name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c))
        {
            return Err(
                "fleet_publish.name uses letters, digits, `-`, `_` and `.` (and may not be `local`)"
                    .to_owned(),
            );
        }
        if let Some(pin) = &self.certificate_pin {
            OutboundTls::parse_pin(pin)
                .map_err(|e| format!("fleet_publish.certificate_pin: {e}"))?;
        }
        if let Some(pem) = &self.ca_cert_pem {
            OutboundTls::validate_ca(pem).map_err(|e| format!("fleet_publish.ca_cert_pem: {e}"))?;
        }
        Ok(())
    }

    fn options(&self, allowed_networks: Vec<(IpAddr, u8)>) -> Result<OutboundOptions, String> {
        Ok(OutboundOptions {
            tls: OutboundTls {
                ca_pem: self.ca_cert_pem.clone(),
                pin: self
                    .certificate_pin
                    .as_deref()
                    .map(OutboundTls::parse_pin)
                    .transpose()?,
                pin_only: false,
            },
            addresses: AddressPolicy::peers(allowed_networks),
        })
    }
}

/// How often a publisher sends its summary.
const PUBLISH_INTERVAL: Duration = Duration::from_secs(2);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_BACKOFF: Duration = Duration::from_secs(30);
const MAX_HEAD_LINE: usize = 16 * 1024;
const MAX_HEAD_LINES: usize = 64;
const MAX_HEAD_BYTES: usize = 64 * 1024;
const MAX_EVENT_LINE: usize = 1024 * 1024;
const MAX_EVENT_BYTES: usize = 1024 * 1024;
const MAX_EVENT_NAME: usize = 256;

fn random_u64() -> u64 {
    let mut bytes = [0u8; 8];
    let _ = getrandom::getrandom(&mut bytes);
    u64::from_le_bytes(bytes)
}

trait Duplex: Read + Write + Send {}
impl<T: Read + Write + Send> Duplex for T {}

/// Publish this cluster's telemetry to the hub until `stop` is set.
pub(crate) fn run(
    config: FleetPublishConfig,
    local: Arc<LocalTelemetry>,
    runtime: Arc<ClusterRuntimeState>,
    stop: Arc<AtomicBool>,
) {
    let mut failures: u32 = 0;
    // Do not dial in lockstep with every other cluster after a fleet restart.
    let mut next = Instant::now() + Duration::from_millis(random_u64() % 3000);
    while !stop.load(Ordering::Acquire) {
        if Instant::now() < next {
            std::thread::sleep(Duration::from_millis(200));
            continue;
        }
        match publish_once(&config, &local, &runtime, &stop) {
            Ok(()) => failures = 0,
            Err(message) => {
                failures = failures.saturating_add(1);
                tracing::warn!(hub = %config.hub_url, error = %message, "fleet publishing stopped");
            }
        }
        let ceiling = Duration::from_millis(500)
            .saturating_mul(1u32 << failures.min(6))
            .min(MAX_BACKOFF);
        let millis = u64::try_from(ceiling.as_millis()).unwrap_or(30_000).max(1);
        next = Instant::now() + Duration::from_millis(random_u64() % millis + 200);
    }
}

fn publish_once(
    config: &FleetPublishConfig,
    local: &LocalTelemetry,
    runtime: &ClusterRuntimeState,
    stop: &AtomicBool,
) -> Result<(), String> {
    let endpoint = OutboundEndpoint::parse(&config.hub_url).map_err(|e| e.to_string())?;
    let allow = runtime.allowed_networks.read().clone();
    let options = config.options(allow)?;
    let tcp = crate::outbound::connect_policy(
        &endpoint.host,
        endpoint.port,
        Instant::now() + CONNECT_TIMEOUT,
        &options.addresses,
    )?;
    let _ = tcp.set_nodelay(true);
    let _ = tcp.set_read_timeout(Some(Duration::from_secs(10)));
    let _ = tcp.set_write_timeout(Some(Duration::from_secs(10)));
    let mut stream: Box<dyn Duplex> = if endpoint.secure {
        let name = ServerName::try_from(endpoint.host.clone())
            .map_err(|_| "invalid TLS server name".to_owned())?;
        let connection = rustls::ClientConnection::new(options.tls.client_config()?, name)
            .map_err(|e| format!("TLS setup failed: {e}"))?;
        Box::new(rustls::StreamOwned::new(connection, tcp))
    } else {
        Box::new(tcp) as Box<dyn Duplex>
    };
    let request = format!(
        "GET /v1/cluster/fleet/publish HTTP/1.1\r\nHost: {}\r\nUser-Agent: spyddb-fleet\r\nAuthorization: Bearer {}\r\nX-Spyd-Cluster-Name: {}\r\n\r\n",
        endpoint.authority, config.token, config.name
    );
    stream
        .write_all(request.as_bytes())
        .and_then(|()| stream.flush())
        .map_err(|e| format!("could not reach the hub: {e}"))?;
    let status = read_head(&mut stream)?;
    if status != 200 {
        return Err(format!("the hub refused publishing (HTTP {status})"));
    }
    tracing::info!(hub = %config.hub_url, name = %config.name, "publishing fleet telemetry");
    while !stop.load(Ordering::Acquire) {
        let mut frame = Vec::with_capacity(1024);
        frame.extend_from_slice(b"event: telemetry\ndata: ");
        frame.extend_from_slice(&local.summary());
        frame.extend_from_slice(b"\n\n");
        stream
            .write_all(&frame)
            .and_then(|()| stream.flush())
            .map_err(|e| format!("the hub stopped reading: {e}"))?;
        let until = Instant::now() + PUBLISH_INTERVAL;
        while Instant::now() < until && !stop.load(Ordering::Acquire) {
            std::thread::sleep(Duration::from_millis(100));
        }
    }
    Ok(())
}

/// Read one bounded line from `reader` (up to `limit` bytes excluding `\n`).
fn read_bounded_line<R: BufRead>(reader: &mut R, limit: usize) -> Result<Option<String>, String> {
    let mut raw = Vec::new();
    loop {
        let available = reader
            .fill_buf()
            .map_err(|e| format!("the hub's answer was cut short: {e}"))?;
        if available.is_empty() {
            if raw.is_empty() {
                return Ok(None);
            }
            break;
        }
        match available.iter().position(|b| *b == b'\n') {
            Some(pos) => {
                if raw.len().saturating_add(pos) > limit {
                    return Err("the hub's response header line is too long".to_owned());
                }
                raw.extend_from_slice(&available[..pos]);
                reader.consume(pos + 1);
                break;
            }
            None => {
                let len = available.len();
                if raw.len().saturating_add(len) > limit {
                    return Err("the hub's response header line is too long".to_owned());
                }
                raw.extend_from_slice(available);
                reader.consume(len);
            }
        }
    }
    if raw.last() == Some(&b'\r') {
        raw.pop();
    }
    String::from_utf8(raw)
        .map(Some)
        .map_err(|_| "the hub answered with invalid UTF-8".to_owned())
}

/// Read the bounded HTTP response head; returns the status code.
fn read_head<R: Read>(stream: &mut R) -> Result<u16, String> {
    let mut reader = BufReader::with_capacity(4096, stream);
    let status_line = read_bounded_line(&mut reader, MAX_HEAD_LINE)?
        .ok_or_else(|| "no answer from the hub".to_owned())?;
    let mut total_bytes = status_line.len();
    let status = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .ok_or_else(|| "the hub did not answer HTTP".to_owned())?;
    let mut headers = 0usize;
    while let Some(line) = read_bounded_line(&mut reader, MAX_HEAD_LINE)? {
        if line.is_empty() {
            break;
        }
        headers += 1;
        total_bytes = total_bytes.saturating_add(line.len());
        if headers > MAX_HEAD_LINES || total_bytes > MAX_HEAD_BYTES {
            return Err("the hub's response headers exceeded the limit".to_owned());
        }
    }
    // Anything the hub sends after its headers is a keep-alive comment;
    // BufReader may hold some of it, which is safe to drop.
    Ok(status)
}

/// An upgraded HTTP connection handed from `http.rs` to `FleetHub`'s async
/// publisher reader without keeping an OS thread per publisher.
pub(crate) enum InboundStream {
    Plain(std::net::TcpStream),
    Tls(Box<rustls::StreamOwned<rustls::ServerConnection, std::net::TcpStream>>),
}

enum AsyncInbound {
    Plain(tokio::net::TcpStream),
    Tls {
        conn: Box<rustls::ServerConnection>,
        sock: tokio::net::TcpStream,
    },
}

impl AsyncInbound {
    fn from_inbound(stream: InboundStream) -> std::io::Result<Self> {
        match stream {
            InboundStream::Plain(tcp) => {
                tcp.set_nonblocking(true)?;
                Ok(Self::Plain(tokio::net::TcpStream::from_std(tcp)?))
            }
            InboundStream::Tls(tls) => {
                let rustls::StreamOwned { conn, sock } = *tls;
                sock.set_nonblocking(true)?;
                Ok(Self::Tls {
                    conn: Box::new(conn),
                    sock: tokio::net::TcpStream::from_std(sock)?,
                })
            }
        }
    }

    async fn read_chunk(&mut self, dst: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Self::Plain(sock) => sock.read(dst).await,
            Self::Tls { conn, sock } => loop {
                while conn.wants_write() {
                    let mut wire = Vec::new();
                    conn.write_tls(&mut wire)?;
                    if !wire.is_empty() {
                        sock.write_all(&wire).await?;
                    }
                }
                match conn.reader().read(dst) {
                    Ok(0) => return Ok(0),
                    Ok(n) => return Ok(n),
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
                    Err(error) => return Err(error),
                }
                let mut cipher = [0u8; 8192];
                let n = sock.read(&mut cipher).await?;
                if n == 0 {
                    return Ok(0);
                }
                let mut cursor = Cursor::new(&cipher[..n]);
                while (cursor.position() as usize) < n {
                    let consumed = conn.read_tls(&mut cursor)?;
                    if consumed == 0 {
                        break;
                    }
                    conn.process_new_packets()
                        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
                }
            },
        }
    }
}

/// Ensures `FleetHub::inbound_disconnected` runs exactly once even if the task
/// is aborted during shutdown.
struct DisconnectGuard {
    hub: Arc<crate::fleet::FleetHub>,
    name: String,
    generation: u64,
    reason: Option<String>,
}

impl DisconnectGuard {
    fn finish(mut self, reason: String) {
        self.reason = Some(reason);
    }
}

impl Drop for DisconnectGuard {
    fn drop(&mut self) {
        let reason = self
            .reason
            .take()
            .unwrap_or_else(|| "the hub stopped".to_owned());
        self.hub
            .inbound_disconnected(&self.name, self.generation, reason);
    }
}

/// The hub side: read one publisher's events asynchronously on the fleet
/// runtime until it goes away or violates size/idle limits.
pub(crate) async fn read_publisher_async(
    hub: Arc<crate::fleet::FleetHub>,
    name: String,
    generation: u64,
    stream: InboundStream,
    buffered: Vec<u8>,
) {
    let guard = DisconnectGuard {
        hub: Arc::clone(&hub),
        name: name.clone(),
        generation,
        reason: None,
    };
    let mut reader = match AsyncInbound::from_inbound(stream) {
        Ok(reader) => reader,
        Err(error) => {
            guard.finish(error.to_string());
            return;
        }
    };
    let reason = drive_publisher(&hub, &name, generation, &mut reader, buffered).await;
    guard.finish(reason);
}

async fn drive_publisher(
    hub: &crate::fleet::FleetHub,
    name: &str,
    generation: u64,
    reader: &mut AsyncInbound,
    buffered: Vec<u8>,
) -> String {
    const IDLE: Duration = Duration::from_secs(45);
    const POLL_STEP: Duration = Duration::from_secs(2);
    const MIN_GAP: Duration = Duration::from_millis(500);

    let mut pending = buffered;
    let mut event = String::new();
    let mut data = String::new();
    let mut last_data = Instant::now();
    let mut last_applied: Option<Instant> = None;
    let mut chunk = [0u8; 8192];

    loop {
        if !hub.inbound_current(name, generation) {
            return "replaced by a newer connection or the link was removed".to_owned();
        }
        // Drain every complete line already in `pending`.
        while let Some(pos) = pending.iter().position(|b| *b == b'\n') {
            if pos > MAX_EVENT_LINE {
                return "an event line is too long".to_owned();
            }
            let raw_line: Vec<u8> = pending.drain(..=pos).collect();
            last_data = Instant::now();
            let text = String::from_utf8_lossy(&raw_line).trim_end().to_owned();
            if text.is_empty() {
                let due = last_applied.is_none_or(|at| at.elapsed() >= MIN_GAP);
                if event == "telemetry" && !data.is_empty() && due {
                    hub.inbound_summary(name, generation, serde_json::from_str(&data).ok());
                    last_applied = Some(Instant::now());
                }
                event.clear();
                data.clear();
            } else if let Some(value) = text.strip_prefix("event: ") {
                if value.len() > MAX_EVENT_NAME {
                    return "an event name is too long".to_owned();
                }
                event = value.to_owned();
            } else if let Some(value) = text.strip_prefix("data: ") {
                let extra = value.len().saturating_add(usize::from(!data.is_empty()));
                if data.len().saturating_add(extra) > MAX_EVENT_BYTES {
                    return "an event payload is too large".to_owned();
                }
                if !data.is_empty() {
                    data.push('\n');
                }
                data.push_str(value);
            }
        }
        if pending.len() > MAX_EVENT_LINE {
            return "an event line is too long".to_owned();
        }
        if last_data.elapsed() > IDLE {
            return "the publisher went quiet".to_owned();
        }
        match tokio::time::timeout(POLL_STEP, reader.read_chunk(&mut chunk)).await {
            Ok(Ok(0)) => return "the publisher closed the connection".to_owned(),
            Ok(Ok(n)) => pending.extend_from_slice(&chunk[..n]),
            Ok(Err(error)) => return error.to_string(),
            Err(_) => continue, // re-check `inbound_current` and `IDLE`
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_refuses_plaintext_remote_hub_and_reserved_local_name() {
        let remote_http = FleetPublishConfig {
            hub_url: "http://10.0.0.5:8080".to_owned(),
            token: "secret".to_owned(),
            name: "edge".to_owned(),
            ca_cert_pem: None,
            certificate_pin: None,
        };
        assert!(remote_http.validate().is_err());

        let local_http = FleetPublishConfig {
            hub_url: "http://127.0.0.1:8080".to_owned(),
            ..remote_http.clone()
        };
        assert!(local_http.validate().is_ok());

        let reserved_name = FleetPublishConfig {
            hub_url: "https://hub.example:8443".to_owned(),
            name: "local".to_owned(),
            ..remote_http
        };
        assert!(reserved_name.validate().is_err());
    }

    #[test]
    fn read_head_bounds_line_length_and_header_count() {
        let mut ok = Cursor::new(b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\n");
        assert_eq!(read_head(&mut ok).unwrap(), 200);

        let oversized_line = format!("HTTP/1.1 200 OK\r\nX-Big: {}\r\n\r\n", "a".repeat(MAX_HEAD_LINE + 16));
        let mut cursor = Cursor::new(oversized_line.into_bytes());
        assert!(read_head(&mut cursor).is_err());

        let mut too_many = String::from("HTTP/1.1 200 OK\r\n");
        for i in 0..=MAX_HEAD_LINES {
            too_many.push_str(&format!("X-H{i}: v\r\n"));
        }
        too_many.push_str("\r\n");
        let mut cursor = Cursor::new(too_many.into_bytes());
        assert!(read_head(&mut cursor).is_err());
    }
}
