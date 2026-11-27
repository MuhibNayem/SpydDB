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
//! another cluster. The hub hands the socket to a bounded reader thread, so
//! publishers never hold HTTP workers.

use std::io::{BufRead, BufReader, Read, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use rustls::pki_types::ServerName;
use serde::{Deserialize, Serialize};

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
        OutboundEndpoint::parse(&self.hub_url)
            .map_err(|e| format!("fleet_publish.hub_url: {e}"))?;
        if self.token.is_empty() || self.token.contains(|c: char| c.is_control() || c == ' ') {
            return Err("fleet_publish.token must be a printable token without spaces".to_owned());
        }
        if self.name.is_empty()
            || self.name.len() > 128
            || !self
                .name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c))
        {
            return Err("fleet_publish.name uses letters, digits, `-`, `_` and `.`".to_owned());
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

    fn options(&self) -> Result<OutboundOptions, String> {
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
            addresses: AddressPolicy::peers(Vec::new()),
        })
    }
}

/// How often a publisher sends its summary.
const PUBLISH_INTERVAL: Duration = Duration::from_secs(2);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_BACKOFF: Duration = Duration::from_secs(30);

fn random_u64() -> u64 {
    let mut bytes = [0u8; 8];
    let _ = getrandom::getrandom(&mut bytes);
    u64::from_le_bytes(bytes)
}

trait Duplex: Read + Write + Send {}
impl<T: Read + Write + Send> Duplex for T {}

/// Publish this cluster's telemetry to the hub until `stop` is set.
pub(crate) fn run(config: FleetPublishConfig, local: Arc<LocalTelemetry>, stop: Arc<AtomicBool>) {
    let mut failures: u32 = 0;
    // Do not dial in lockstep with every other cluster after a fleet restart.
    let mut next = Instant::now() + Duration::from_millis(random_u64() % 3000);
    while !stop.load(Ordering::Acquire) {
        if Instant::now() < next {
            std::thread::sleep(Duration::from_millis(200));
            continue;
        }
        match publish_once(&config, &local, &stop) {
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
    stop: &AtomicBool,
) -> Result<(), String> {
    let endpoint = OutboundEndpoint::parse(&config.hub_url).map_err(|e| e.to_string())?;
    let options = config.options()?;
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

/// Read the response head; returns the status code.
fn read_head(stream: &mut Box<dyn Duplex>) -> Result<u16, String> {
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader
        .read_line(&mut line)
        .map_err(|e| format!("no answer from the hub: {e}"))?;
    let status = line
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .ok_or_else(|| "the hub did not answer HTTP".to_owned())?;
    loop {
        line.clear();
        let read = reader
            .read_line(&mut line)
            .map_err(|e| format!("the hub's answer was cut short: {e}"))?;
        if read == 0 || line == "\r\n" || line == "\n" {
            break;
        }
    }
    // Anything the hub sends after its headers is a keep-alive comment;
    // BufReader may hold some of it, which is safe to drop.
    Ok(status)
}

/// The hub side: read one publisher's events until it goes away.
pub(crate) fn read_publisher(
    hub: Arc<crate::fleet::FleetHub>,
    name: String,
    generation: u64,
    stream: Box<dyn Read + Send>,
) {
    const MAX_LINE: usize = 1024 * 1024;
    const IDLE: Duration = Duration::from_secs(45);
    const MIN_GAP: Duration = Duration::from_millis(500);
    let mut reader = BufReader::with_capacity(16 * 1024, stream);
    let mut line: Vec<u8> = Vec::new();
    let mut event = String::new();
    let mut data = String::new();
    let mut last_data = Instant::now();
    let mut last_applied: Option<Instant> = None;
    let reason = loop {
        if !hub.inbound_current(&name, generation) {
            break "replaced by a newer connection or the link was removed".to_owned();
        }
        if last_data.elapsed() > IDLE {
            break "the publisher went quiet".to_owned();
        }
        match reader.read_until(b'\n', &mut line) {
            Ok(0) => break "the publisher closed the connection".to_owned(),
            Ok(_) => {}
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                if line.len() > MAX_LINE {
                    break "an event line is too long".to_owned();
                }
                continue;
            }
            Err(error) => break error.to_string(),
        }
        if line.len() > MAX_LINE {
            break "an event line is too long".to_owned();
        }
        if line.last() != Some(&b'\n') {
            continue; // partial line; more is coming
        }
        last_data = Instant::now();
        let text = String::from_utf8_lossy(&line).trim_end().to_owned();
        line.clear();
        if text.is_empty() {
            // Rate-limit what a publisher can make the hub do.
            let due = last_applied.is_none_or(|at| at.elapsed() >= MIN_GAP);
            if event == "telemetry" && !data.is_empty() && due {
                hub.inbound_summary(&name, generation, serde_json::from_str(&data).ok());
                last_applied = Some(Instant::now());
            }
            event.clear();
            data.clear();
        } else if let Some(value) = text.strip_prefix("event: ") {
            event = value.to_owned();
        } else if let Some(value) = text.strip_prefix("data: ") {
            data.push_str(value);
        }
    };
    hub.inbound_disconnected(&name, generation, reason);
}
