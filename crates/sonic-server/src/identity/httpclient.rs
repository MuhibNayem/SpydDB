//! A deliberately small HTTPS client for OIDC token exchange and JWKS fetch.
//!
//! The server has no HTTP framework and does not want one: the identity
//! federation code needs exactly one operation, "POST or GET this URL, send a
//! bounded body, read a bounded body, and never follow a redirect". Keeping it
//! here means the trust decision (which certificate chain, which host) is in
//! one auditable place.
//!
//! Properties that matter for security:
//!
//! - TLS is required unless the host is a loopback literal, which is only
//!   reachable by an operator on the same machine and exists so a test IdP can
//!   run without a public certificate.
//! - Certificate verification uses [`webpki_roots`] plus an optional pinned CA
//!   bundle. There is no "insecure" switch.
//! - Redirects are never followed. A 3xx is a failure.
//! - The response is bounded before it is buffered, so an IdP cannot exhaust
//!   memory.
//! - The `Host` header is derived from the URL, never from the caller.

use std::io::{Read, Write};
use std::net::{IpAddr, SocketAddr, TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rustls::pki_types::ServerName;
use rustls::{ClientConnection, RootCertStore, StreamOwned};

/// The largest response body any identity exchange may return.
pub(crate) const MAX_RESPONSE_BYTES: usize = 512 * 1024;
const MAX_HEADER_BYTES: usize = 16 * 1024;

/// A parsed endpoint. Only absolute `http`/`https` URLs are accepted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Endpoint {
    pub(crate) secure: bool,
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) path: String,
    /// The `Host` header value, including a non-default port.
    pub(crate) authority: String,
}

impl Endpoint {
    pub(crate) fn parse(url: &str) -> Result<Endpoint, String> {
        let (secure, rest) = if let Some(rest) = url.strip_prefix("https://") {
            (true, rest)
        } else if let Some(rest) = url.strip_prefix("http://") {
            (false, rest)
        } else {
            return Err("the URL must be absolute and use http or https".to_owned());
        };
        if rest.is_empty() {
            return Err("the URL has no host".to_owned());
        }
        let (authority, path) = match rest.find('/') {
            Some(index) => (&rest[..index], &rest[index..]),
            None => (rest, "/"),
        };
        if authority.contains('@') {
            return Err("a URL may not carry user information".to_owned());
        }
        let (host, port) = match authority.rsplit_once(':') {
            Some((host, port)) if !host.starts_with('[') || host.ends_with(']') => {
                let port = port
                    .parse::<u16>()
                    .map_err(|_| "the URL port is not a number".to_owned())?;
                (host, port)
            }
            _ => (authority, if secure { 443 } else { 80 }),
        };
        let host = host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .to_owned();
        if host.is_empty() || host.len() > 253 {
            return Err("the URL host is empty or too long".to_owned());
        }
        if host.contains(|character: char| {
            character.is_control() || character.is_whitespace() || character == '/'
        }) {
            return Err("the URL host contains an invalid character".to_owned());
        }
        if path.len() > 2048 || path.contains(|character: char| character.is_control()) {
            return Err("the URL path is empty or too long".to_owned());
        }
        let authority = if (secure && port == 443) || (!secure && port == 80) {
            host.clone()
        } else if host.contains(':') {
            format!("[{host}]:{port}")
        } else {
            format!("{host}:{port}")
        };
        Ok(Endpoint {
            secure,
            host,
            port,
            path: path.to_owned(),
            authority,
        })
    }

    /// Whether the endpoint is a plaintext loopback address.
    pub(crate) fn is_loopback(&self) -> bool {
        self.host == "localhost"
            || self
                .host
                .parse::<IpAddr>()
                .is_ok_and(|address| address.is_loopback())
    }
}

/// One HTTP response, with a bounded body.
pub(crate) struct Response {
    pub(crate) status: u16,
    pub(crate) body: Vec<u8>,
}

impl Response {
    pub(crate) fn json(&self) -> Result<serde_json::Value, String> {
        if self.body.len() > MAX_RESPONSE_BYTES {
            return Err("the response is larger than the identity bound".to_owned());
        }
        serde_json::from_slice(&self.body).map_err(|_| "the response is not valid JSON".to_owned())
    }
}

/// How to reach the peer's certificate chain.
#[derive(Clone, Default)]
pub(crate) struct TlsPolicy {
    /// Extra PEM certificates trusted in addition to the public roots.
    pub(crate) extra_ca_pem: Option<Vec<u8>>,
}

impl std::fmt::Debug for TlsPolicy {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TlsPolicy")
            .field("pinned_ca", &self.extra_ca_pem.is_some())
            .finish()
    }
}

struct Request<'a> {
    method: &'a str,
    endpoint: &'a Endpoint,
    content_type: Option<&'a str>,
    body: Option<&'a [u8]>,
    accept: &'a str,
    timeout: Duration,
    tls: &'a TlsPolicy,
}

/// GET a JSON document, refusing redirects and oversized bodies.
pub(crate) fn get_json(
    url: &str,
    accept: &str,
    timeout: Duration,
    tls: &TlsPolicy,
) -> Result<Response, String> {
    let endpoint = Endpoint::parse(url)?;
    let response = exchange(Request {
        method: "GET",
        endpoint: &endpoint,
        content_type: None,
        body: None,
        accept,
        timeout,
        tls,
    })?;
    Ok(response)
}

/// POST a form body and return the JSON response.
pub(crate) fn post_form(
    url: &str,
    body: &[u8],
    timeout: Duration,
    tls: &TlsPolicy,
) -> Result<Response, String> {
    let endpoint = Endpoint::parse(url)?;
    exchange(Request {
        method: "POST",
        endpoint: &endpoint,
        content_type: Some("application/x-www-form-urlencoded"),
        body: Some(body),
        accept: "application/json",
        timeout,
        tls,
    })
}

fn exchange(request: Request<'_>) -> Result<Response, String> {
    if request.endpoint.secure {
        secure_exchange(request)
    } else {
        if !request.endpoint.is_loopback() {
            return Err("plaintext identity endpoints are only allowed on loopback".to_owned());
        }
        plain_exchange(request)
    }
}

fn address(endpoint: &Endpoint, timeout: Duration) -> Result<SocketAddr, String> {
    let deadline = Instant::now() + timeout;
    let mut last = String::from("the host resolves to nothing");
    for address in (endpoint.host.as_str(), endpoint.port)
        .to_socket_addrs()
        .map_err(|_| "the identity endpoint host cannot be resolved".to_owned())?
    {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        match TcpStream::connect_timeout(&address, remaining) {
            Ok(stream) => return Ok(stream_peer(stream)),
            Err(error) => last = error.to_string(),
        }
    }
    Err(format!("the identity endpoint cannot be reached: {last}"))
}

fn stream_peer(stream: TcpStream) -> SocketAddr {
    stream
        .peer_addr()
        .unwrap_or_else(|_| SocketAddr::from(([127, 0, 0, 1], 0)))
}

fn request_bytes(request: &Request<'_>) -> Result<Vec<u8>, String> {
    let mut head = String::with_capacity(512);
    head.push_str(request.method);
    head.push(' ');
    head.push_str(&request.endpoint.path);
    head.push_str(" HTTP/1.1\r\nHost: ");
    head.push_str(&request.endpoint.authority);
    head.push_str("\r\nUser-Agent: sonicdb-identity\r\nAccept: ");
    head.push_str(request.accept);
    head.push_str("\r\nConnection: close\r\n");
    if let Some(content_type) = request.content_type {
        head.push_str("Content-Type: ");
        head.push_str(content_type);
        head.push_str("\r\n");
    }
    if let Some(body) = request.body {
        head.push_str("Content-Length: ");
        head.push_str(&body.len().to_string());
        head.push_str("\r\n");
    }
    head.push_str("\r\n");
    let mut bytes = head.into_bytes();
    if let Some(body) = request.body {
        bytes.extend_from_slice(body);
    }
    if bytes.len() > MAX_RESPONSE_BYTES {
        return Err("the identity request is larger than the bound".to_owned());
    }
    Ok(bytes)
}

fn plain_exchange(request: Request<'_>) -> Result<Response, String> {
    let address = address(request.endpoint, request.timeout)?;
    let mut stream = TcpStream::connect(address).map_err(|_| "connect failed".to_owned())?;
    let deadline = Instant::now() + request.timeout;
    configure(&stream, deadline);
    let bytes = request_bytes(&request)?;
    write_all(&mut stream, &bytes, deadline)?;
    read_response(&mut stream, deadline)
}

fn secure_exchange(request: Request<'_>) -> Result<Response, String> {
    let mut roots = RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    if let Some(pem) = request.tls.extra_ca_pem.as_deref() {
        for certificate in rustls_pemfile_certificates(pem)? {
            roots
                .add(certificate)
                .map_err(|_| "a pinned CA certificate is not valid".to_owned())?;
        }
    }
    let configuration = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let name = ServerName::try_from(request.endpoint.host.clone())
        .map_err(|_| "the identity endpoint host is not a valid server name".to_owned())?;
    let address = address(request.endpoint, request.timeout)?;
    let stream = TcpStream::connect(address).map_err(|_| "connect failed".to_owned())?;
    let deadline = Instant::now() + request.timeout;
    configure(&stream, deadline);
    let connection = ClientConnection::new(Arc::new(configuration), name)
        .map_err(|_| "the TLS client cannot start".to_owned())?;
    let mut stream = StreamOwned::new(connection, stream);
    let bytes = request_bytes(&request)?;
    write_all(&mut stream, &bytes, deadline)?;
    let response = read_response(&mut stream, deadline)?;
    stream.conn.send_close_notify();
    Ok(response)
}

fn configure(stream: &TcpStream, deadline: Instant) {
    let remaining = deadline.saturating_duration_since(Instant::now());
    let _ = stream.set_read_timeout(Some(remaining.max(Duration::from_millis(1))));
    let _ = stream.set_write_timeout(Some(remaining.max(Duration::from_millis(1))));
    let _ = stream.set_nodelay(true);
}

/// Read PEM certificates without pulling in a PEM crate: the identity
/// configuration only ever needs the DER body of `CERTIFICATE` blocks.
pub(crate) fn rustls_pemfile_certificates(
    pem: &[u8],
) -> Result<Vec<rustls::pki_types::CertificateDer<'static>>, String> {
    const BEGIN: &[u8] = b"-----BEGIN CERTIFICATE-----";
    const END: &[u8] = b"-----END CERTIFICATE-----";
    let mut certificates = Vec::new();
    let mut cursor = pem;
    while let Some(start) = find(cursor, BEGIN) {
        let body = &cursor[start + BEGIN.len()..];
        let Some(end) = find(body, END) else {
            return Err("a PEM certificate block is not terminated".to_owned());
        };
        let der = base64_decode(&body[..end])?;
        certificates.push(rustls::pki_types::CertificateDer::from(der));
        cursor = &body[end + END.len()..];
    }
    if certificates.is_empty() {
        return Err("the CA file contains no certificate".to_owned());
    }
    Ok(certificates)
}

/// The public alias used by the identity providers.
pub(crate) fn base64_decode(text: &[u8]) -> Result<Vec<u8>, String> {
    use base64::Engine as _;
    let cleaned: Vec<u8> = text
        .iter()
        .copied()
        .filter(|byte| !byte.is_ascii_whitespace())
        .collect();
    base64::engine::general_purpose::STANDARD
        .decode(&cleaned)
        .map_err(|_| "a base64 value is malformed".to_owned())
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

fn write_all<W: Write>(writer: &mut W, bytes: &[u8], deadline: Instant) -> Result<(), String> {
    let mut written = 0usize;
    while written < bytes.len() {
        if Instant::now() >= deadline {
            return Err("the identity request timed out".to_owned());
        }
        match writer.write(&bytes[written..]) {
            Ok(0) => return Err("the identity endpoint accepted no bytes".to_owned()),
            Ok(count) => written += count,
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                continue;
            }
            Err(_) => return Err("the identity request cannot be written".to_owned()),
        }
    }
    writer
        .flush()
        .map_err(|_| "the identity request cannot be flushed".to_owned())
}

fn read_response<R: Read>(reader: &mut R, deadline: Instant) -> Result<Response, String> {
    let mut buffer = Vec::with_capacity(4096);
    let mut chunk = [0u8; 4096];
    let body_start;
    let status;
    let mut content_length = None;
    let mut chunked = false;
    loop {
        if let Some(index) = find(&buffer, b"\r\n\r\n") {
            let head = &buffer[..index];
            let head = std::str::from_utf8(head)
                .map_err(|_| "the identity response headers are not UTF-8".to_owned())?;
            let mut lines = head.split("\r\n");
            let status_line = lines
                .next()
                .ok_or_else(|| "the identity response has no status line".to_owned())?;
            let mut parts = status_line.splitn(3, ' ');
            let version = parts.next().unwrap_or_default();
            if !version.starts_with("HTTP/1.") {
                return Err("the identity response is not HTTP/1.x".to_owned());
            }
            status = parts
                .next()
                .and_then(|code| code.parse::<u16>().ok())
                .ok_or_else(|| "the identity response has no status code".to_owned())?;
            for line in lines {
                let Some((name, value)) = line.split_once(':') else {
                    return Err("the identity response has a malformed header".to_owned());
                };
                let value = value.trim();
                if name.eq_ignore_ascii_case("content-length") {
                    content_length = Some(
                        value
                            .parse::<usize>()
                            .map_err(|_| "Content-Length is not a number".to_owned())?,
                    );
                } else if name.eq_ignore_ascii_case("transfer-encoding") {
                    chunked = value.eq_ignore_ascii_case("chunked");
                }
            }
            body_start = index + 4;
            break;
        }
        if buffer.len() > MAX_HEADER_BYTES {
            return Err("the identity response headers exceed the bound".to_owned());
        }
        if Instant::now() >= deadline {
            return Err("the identity response timed out".to_owned());
        }
        match reader.read(&mut chunk) {
            Ok(0) => return Err("the identity endpoint closed before a response".to_owned()),
            Ok(count) => buffer.extend_from_slice(&chunk[..count]),
            Err(error)
                if matches!(
                    error.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                continue;
            }
            Err(_) => return Err("the identity response cannot be read".to_owned()),
        }
    }
    if (300..400).contains(&status) {
        return Err("the identity endpoint answered with a redirect".to_owned());
    }
    let mut body = buffer[body_start..].to_vec();
    if chunked {
        body = read_chunked(reader, body, deadline)?;
    } else if let Some(length) = content_length {
        if length > MAX_RESPONSE_BYTES {
            return Err("the identity response is larger than the bound".to_owned());
        }
        while body.len() < length {
            if Instant::now() >= deadline {
                return Err("the identity response timed out".to_owned());
            }
            match reader.read(&mut chunk) {
                Ok(0) => break,
                Ok(count) => body.extend_from_slice(&chunk[..count]),
                Err(error)
                    if matches!(
                        error.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) =>
                {
                    continue;
                }
                Err(_) => return Err("the identity response cannot be read".to_owned()),
            }
        }
        body.truncate(length);
    } else {
        while body.len() <= MAX_RESPONSE_BYTES {
            if Instant::now() >= deadline {
                return Err("the identity response timed out".to_owned());
            }
            match reader.read(&mut chunk) {
                Ok(0) => break,
                Ok(count) => body.extend_from_slice(&chunk[..count]),
                Err(error)
                    if matches!(
                        error.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) =>
                {
                    continue;
                }
                Err(_) => break,
            }
        }
    }
    if body.len() > MAX_RESPONSE_BYTES {
        return Err("the identity response is larger than the bound".to_owned());
    }
    Ok(Response { status, body })
}

fn read_chunked<R: Read>(
    reader: &mut R,
    mut buffered: Vec<u8>,
    deadline: Instant,
) -> Result<Vec<u8>, String> {
    let mut body = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        let line_end = loop {
            if let Some(index) = find(&buffered, b"\r\n") {
                break index;
            }
            if buffered.len() > MAX_HEADER_BYTES {
                return Err("a chunk header exceeds the bound".to_owned());
            }
            if Instant::now() >= deadline {
                return Err("the identity response timed out".to_owned());
            }
            match reader.read(&mut chunk) {
                Ok(0) => return Err("the identity response ended inside a chunk".to_owned()),
                Ok(count) => buffered.extend_from_slice(&chunk[..count]),
                Err(error)
                    if matches!(
                        error.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) =>
                {
                    continue;
                }
                Err(_) => return Err("the identity response cannot be read".to_owned()),
            }
        };
        let header = std::str::from_utf8(&buffered[..line_end])
            .map_err(|_| "a chunk header is not UTF-8".to_owned())?;
        let size = usize::from_str_radix(header.split(';').next().unwrap_or_default().trim(), 16)
            .map_err(|_| "a chunk size is not hexadecimal".to_owned())?;
        buffered.drain(..line_end + 2);
        if size == 0 {
            break;
        }
        if body.len().saturating_add(size) > MAX_RESPONSE_BYTES {
            return Err("the identity response is larger than the bound".to_owned());
        }
        while buffered.len() < size + 2 {
            if Instant::now() >= deadline {
                return Err("the identity response timed out".to_owned());
            }
            match reader.read(&mut chunk) {
                Ok(0) => return Err("the identity response ended inside a chunk".to_owned()),
                Ok(count) => buffered.extend_from_slice(&chunk[..count]),
                Err(error)
                    if matches!(
                        error.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) =>
                {
                    continue;
                }
                Err(_) => return Err("the identity response cannot be read".to_owned()),
            }
        }
        body.extend_from_slice(&buffered[..size]);
        buffered.drain(..size + 2);
    }
    Ok(body)
}

/// Percent-encode a query or form value using RFC 3986 unreserved characters.
pub(crate) fn percent_encode(value: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            encoded.push(byte as char);
        } else {
            encoded.push('%');
            encoded.push(HEX[(byte >> 4) as usize] as char);
            encoded.push(HEX[(byte & 0x0f) as usize] as char);
        }
    }
    encoded
}

/// Decode a percent-encoded query value. `+` is decoded as a space because
/// `application/x-www-form-urlencoded` uses it that way.
pub(crate) fn percent_decode(value: &str) -> Result<String, String> {
    let mut decoded = Vec::with_capacity(value.len());
    let bytes = value.as_bytes();
    let mut index = 0usize;
    while index < bytes.len() {
        match bytes[index] {
            b'%' => {
                let high = bytes
                    .get(index + 1)
                    .and_then(|byte| (*byte as char).to_digit(16))
                    .ok_or_else(|| "a percent escape is malformed".to_owned())?;
                let low = bytes
                    .get(index + 2)
                    .and_then(|byte| (*byte as char).to_digit(16))
                    .ok_or_else(|| "a percent escape is malformed".to_owned())?;
                decoded.push((high * 16 + low) as u8);
                index += 3;
            }
            b'+' => {
                decoded.push(b' ');
                index += 1;
            }
            byte => {
                decoded.push(byte);
                index += 1;
            }
        }
    }
    String::from_utf8(decoded).map_err(|_| "a query value is not UTF-8".to_owned())
}

/// Decode a percent-encoded value without the form rule that turns `+` into a
/// space.
///
/// The SAML POST binding carries base64, whose alphabet includes `+`. A
/// correct IdP writes `%2B`, but a sloppy one writes a bare `+`, and turning
/// that into a space would silently corrupt every response it signs. Leaving
/// `+` alone is harmless for base64 and strictly more interoperable; it can
/// never widen what a signature accepts, because the decoded bytes are still
/// verified.
pub(crate) fn percent_decode_verbatim(value: &str) -> Result<String, String> {
    let mut decoded = Vec::with_capacity(value.len());
    let bytes = value.as_bytes();
    let mut index = 0usize;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            let high = bytes
                .get(index + 1)
                .and_then(|byte| (*byte as char).to_digit(16))
                .ok_or_else(|| "a percent escape is malformed".to_owned())?;
            let low = bytes
                .get(index + 2)
                .and_then(|byte| (*byte as char).to_digit(16))
                .ok_or_else(|| "a percent escape is malformed".to_owned())?;
            decoded.push((high * 16 + low) as u8);
            index += 3;
        } else {
            decoded.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(decoded).map_err(|_| "a form value is not UTF-8".to_owned())
}

/// Split a form body into key/value pairs, preserving `+` in the values.
///
/// Only the SAML ACS uses this: its one field is base64, where `+` is
/// significant. See [`percent_decode_verbatim`].
pub(crate) fn form_pairs_verbatim(
    body: &str,
    maximum: usize,
) -> Result<Vec<(String, String)>, String> {
    let mut pairs = Vec::new();
    for part in body.split('&') {
        if part.is_empty() {
            continue;
        }
        if pairs.len() >= maximum {
            return Err("the form carries too many fields".to_owned());
        }
        let (name, value) = part.split_once('=').unwrap_or((part, ""));
        pairs.push((
            percent_decode_verbatim(name)?,
            percent_decode_verbatim(value)?,
        ));
    }
    Ok(pairs)
}

/// Split a query string into decoded key/value pairs.
pub(crate) fn query_pairs(query: &str, maximum: usize) -> Result<Vec<(String, String)>, String> {
    let mut pairs = Vec::new();
    for part in query.split('&') {
        if part.is_empty() {
            continue;
        }
        if pairs.len() >= maximum {
            return Err("the query carries too many parameters".to_owned());
        }
        let (name, value) = part.split_once('=').unwrap_or((part, ""));
        pairs.push((percent_decode(name)?, percent_decode(value)?));
    }
    Ok(pairs)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoints_reject_relative_and_credentialed_urls() {
        assert!(Endpoint::parse("/relative").is_err());
        assert!(Endpoint::parse("ftp://example.com/").is_err());
        assert!(Endpoint::parse("https://user:pass@example.com/").is_err());
        assert!(Endpoint::parse("https://example.com:99999/").is_err());
        let endpoint = Endpoint::parse("https://idp.example.com/jwks.json").unwrap();
        assert!(endpoint.secure);
        assert_eq!(endpoint.port, 443);
        assert_eq!(endpoint.authority, "idp.example.com");
        assert_eq!(endpoint.path, "/jwks.json");
        assert!(!endpoint.is_loopback());
    }

    #[test]
    fn loopback_plaintext_is_recognised() {
        assert!(
            Endpoint::parse("http://127.0.0.1:8080/x")
                .unwrap()
                .is_loopback()
        );
        assert!(Endpoint::parse("http://localhost/x").unwrap().is_loopback());
        assert!(!Endpoint::parse("http://10.0.0.1/x").unwrap().is_loopback());
    }

    #[test]
    fn percent_encoding_round_trips() {
        for value in ["a b", "a/b?c=d&e", "üñî", "x+y", ""] {
            let encoded = percent_encode(value);
            assert!(!encoded.contains(' '), "{encoded}");
            // `+` is turned into a space by the form decoder, so only the
            // unreserved and percent-escaped forms round trip.
            if !value.contains('+') {
                assert_eq!(percent_decode(&encoded).unwrap(), value);
            }
        }
    }

    #[test]
    fn a_form_value_keeps_plus_because_base64_needs_it() {
        // A correct IdP percent-encodes the base64 `+`; a sloppy one does not.
        // Both must decode to the same base64 text.
        let encoded = form_pairs_verbatim("SAMLResponse=a%2Bb%2Bc", 8).unwrap();
        assert_eq!(encoded[0].1, "a+b+c");
        let lenient = form_pairs_verbatim("SAMLResponse=a+b+c", 8).unwrap();
        assert_eq!(lenient[0].1, "a+b+c");
        // A space written as `%20` still becomes a space.
        let spaced = form_pairs_verbatim("RelayState=a%20b", 8).unwrap();
        assert_eq!(spaced[0].1, "a b");
    }

    #[test]
    fn query_pairs_are_bounded_and_decoded() {
        let pairs = query_pairs("code=a%20b&state=x%2By", 8).unwrap();
        assert_eq!(
            pairs,
            vec![
                ("code".to_owned(), "a b".to_owned()),
                ("state".to_owned(), "x+y".to_owned())
            ]
        );
        assert!(query_pairs("a=1&b=2&c=3", 2).is_err());
        assert!(query_pairs("a=%zz", 8).is_err());
    }
}
