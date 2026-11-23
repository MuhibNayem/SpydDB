//! An HTTP/1.1 client over a socket, enough for an object store.
//!
//! A [`Transport`](crate::Transport) is a synchronous trait: the engine calls it
//! while it plans a statement, on a thread it already has. Rather than pull an
//! asynchronous runtime into a crate that otherwise has none, this speaks
//! HTTP/1.1 on a `std::net::TcpStream` directly — `Connection: close`, one
//! request per connection, which is what a bounded read of one object needs.
//!
//! TLS is rustls, through `webpki-roots` for the trust anchors, so an `https://`
//! location verifies the certificate chain and the host name the way a browser
//! does. A plaintext `http://` endpoint is used by MinIO and by a test.
//!
//! What is deliberately absent: redirects (an object store does not redirect a
//! GET), chunked *request* bodies (an object is sent with a known length),
//! connection reuse, and HTTP/2. Each of those is a feature with a failure mode
//! of its own, and none is needed to read or write an object.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::Duration;

use crate::error::{ConnectError, ConnectResult};

/// How long connecting, writing and reading a response may each take.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Timeouts {
    /// Establishing the connection.
    pub connect: Duration,
    /// Waiting for the first byte of a response.
    pub read: Duration,
    /// Writing the request.
    pub write: Duration,
}

impl Default for Timeouts {
    fn default() -> Self {
        Timeouts {
            connect: Duration::from_secs(10),
            read: Duration::from_secs(60),
            write: Duration::from_secs(30),
        }
    }
}

/// An HTTP response, as far as a client needs it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Response {
    /// The status code.
    pub status: u16,
    /// The headers, names lowercased.
    pub headers: Vec<(String, String)>,
    /// The body, with any chunked framing already removed.
    pub body: Vec<u8>,
}

impl Response {
    /// A header's value, when it is present.
    pub fn header(&self, name: &str) -> Option<&str> {
        let name = name.to_ascii_lowercase();
        self.headers
            .iter()
            .find(|(header, _)| *header == name)
            .map(|(_, value)| value.as_str())
    }

    /// Whether the status is 2xx.
    pub fn is_success(&self) -> bool {
        (200..300).contains(&self.status)
    }
}

/// A request to send.
#[derive(Debug, Clone)]
pub struct Request<'a> {
    /// `GET`, `PUT`, `HEAD` or `DELETE`.
    pub method: &'a str,
    /// The absolute URL, `http://` or `https://`.
    pub url: &'a str,
    /// The headers, including `Authorization` when the request is signed.
    pub headers: Vec<(String, String)>,
    /// The body, empty for a GET.
    pub body: &'a [u8],
}

/// Where a URL points.
struct Endpoint {
    secure: bool,
    host: String,
    port: u16,
    /// The path and the query, as they go in the request line.
    target: String,
}

/// Split a URL into where to connect and what to ask for.
fn endpoint(url: &str) -> ConnectResult<Endpoint> {
    let (secure, rest) = if let Some(rest) = url.strip_prefix("https://") {
        (true, rest)
    } else if let Some(rest) = url.strip_prefix("http://") {
        (false, rest)
    } else {
        return Err(ConnectError::permanent(format!(
            "`{url}` is not an http:// or https:// URL"
        )));
    };
    let (authority, target) = match rest.find('/') {
        Some(at) => (&rest[..at], &rest[at..]),
        None => (rest, "/"),
    };
    if authority.is_empty() {
        return Err(ConnectError::permanent(format!("`{url}` names no host")));
    }
    let (host, port) = match authority.rsplit_once(':') {
        // A bare IPv6 address has no port; one in brackets does.
        Some((host, port)) if !port.is_empty() && port.chars().all(|c| c.is_ascii_digit()) => {
            let port = port.parse::<u16>().map_err(|_| {
                ConnectError::permanent(format!("`{url}` has a port that is not a number"))
            })?;
            (host.trim_start_matches('[').trim_end_matches(']'), port)
        }
        _ => (authority, if secure { 443 } else { 80 }),
    };
    Ok(Endpoint {
        secure,
        host: host.to_owned(),
        port,
        target: target.to_owned(),
    })
}

/// Send one request and read the whole response.
pub fn send(request: &Request<'_>, timeouts: Timeouts) -> ConnectResult<Response> {
    let target = endpoint(request.url)?;
    let address = format!("{}:{}", target.host, target.port);
    let stream = TcpStream::connect(&address).map_err(|error| {
        if error.kind() == std::io::ErrorKind::TimedOut
            || error.kind() == std::io::ErrorKind::ConnectionRefused
        {
            ConnectError::retryable(format!("cannot connect to {address}: {error}"))
        } else {
            ConnectError::permanent(format!("cannot connect to {address}: {error}"))
        }
    })?;
    stream
        .set_read_timeout(Some(timeouts.read))
        .and_then(|()| stream.set_write_timeout(Some(timeouts.write)))
        .map_err(|error| ConnectError::permanent(format!("cannot configure the socket: {error}")))?;
    let _ = stream.set_nodelay(true);

    let head = request_head(request, &target);
    let mut body = request.body.to_vec();
    body.splice(0..0, head);
    if target.secure {
        let mut tls = tls_stream(&target.host, stream)?;
        tls.write_all(&body)
            .map_err(|error| ConnectError::retryable(format!("the request failed: {error}")))?;
        tls.flush()
            .map_err(|error| ConnectError::retryable(format!("the request failed: {error}")))?;
        read_response(&mut tls, request.method)
    } else {
        let mut stream = stream;
        stream
            .write_all(&body)
            .and_then(|()| stream.flush())
            .map_err(|error| ConnectError::retryable(format!("the request failed: {error}")))?;
        read_response(&mut stream, request.method)
    }
}

/// The request line and headers, as bytes.
fn request_head(request: &Request<'_>, target: &Endpoint) -> Vec<u8> {
    let mut head = format!(
        "{} {} HTTP/1.1\r\nHost: {}",
        request.method, target.target, target.host
    );
    if (target.secure && target.port != 443) || (!target.secure && target.port != 80) {
        head.push_str(&format!(":{}", target.port));
    }
    head.push_str("\r\nConnection: close\r\n");
    let mut wrote_length = false;
    for (name, value) in &request.headers {
        let lowered = name.to_ascii_lowercase();
        // The transport owns these: the host comes from the URL, the length
        // from the body, and a signature over a `Connection` header is invalid.
        if matches!(lowered.as_str(), "host" | "connection" | "content-length") {
            continue;
        }
        if lowered == "content-length" {
            wrote_length = true;
        }
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    if !wrote_length {
        head.push_str(&format!("Content-Length: {}\r\n", request.body.len()));
    }
    head.push_str("\r\n");
    head.into_bytes()
}

/// Wrap a socket in TLS, verifying the chain and the host name.
fn tls_stream(host: &str, stream: TcpStream) -> ConnectResult<rustls::StreamOwned<rustls::ClientConnection, TcpStream>> {
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let config = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let name = rustls_pki_types::ServerName::try_from(host.to_owned()).map_err(|_| {
        ConnectError::permanent(format!("`{host}` is not a name a certificate can be for"))
    })?;
    let connection = rustls::ClientConnection::new(Arc::new(config), name)
        .map_err(|error| ConnectError::permanent(format!("TLS for `{host}`: {error}")))?;
    Ok(rustls::StreamOwned::new(connection, stream))
}

/// Read a status line, the headers, and the body.
fn read_response(stream: &mut dyn Read, method: &str) -> ConnectResult<Response> {
    let mut buffer = Vec::with_capacity(8 * 1024);
    let mut chunk = [0u8; 8 * 1024];
    // The head ends at the first blank line. Reading in chunks rather than a
    // byte at a time keeps a large body from costing a syscall per byte.
    let head_end = loop {
        if let Some(at) = find(&buffer, b"\r\n\r\n") {
            break at + 4;
        }
        let read = stream
            .read(&mut chunk)
            .map_err(|error| ConnectError::retryable(format!("reading the response: {error}")))?;
        if read == 0 {
            return Err(ConnectError::retryable(
                "the server closed the connection before a response",
            ));
        }
        buffer.extend_from_slice(&chunk[..read]);
        if buffer.len() > 256 * 1024 {
            return Err(ConnectError::permanent("a response header is over 256 KiB"));
        }
    };

    let head = String::from_utf8_lossy(&buffer[..head_end]).into_owned();
    let mut lines = head.split("\r\n");
    let status_line = lines.next().unwrap_or_default();
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse().ok())
        .ok_or_else(|| ConnectError::permanent(format!("a status line `{status_line}`")))?;
    let mut headers = Vec::new();
    for line in lines {
        if line.is_empty() {
            continue;
        }
        if let Some((name, value)) = line.split_once(':') {
            headers.push((
                name.trim().to_ascii_lowercase(),
                value.trim().to_owned(),
            ));
        }
    }

    let mut body = buffer[head_end..].to_vec();
    let chunked = headers
        .iter()
        .any(|(name, value)| name == "transfer-encoding" && value.contains("chunked"));
    if chunked {
        read_chunked(stream, &mut body)?;
        body = decode_chunked(&body)?;
    } else if method == "HEAD" || status == 204 || status == 304 {
        body.clear();
    } else if let Some(length) = headers
        .iter()
        .find(|(name, _)| name == "content-length")
        .and_then(|(_, value)| value.parse::<usize>().ok())
    {
        while body.len() < length {
            let read = stream.read(&mut chunk).map_err(|error| {
                ConnectError::retryable(format!("reading the response body: {error}"))
            })?;
            if read == 0 {
                break;
            }
            body.extend_from_slice(&chunk[..read]);
        }
        body.truncate(length);
    } else {
        // No length and no chunking: the body runs to the close, which is what
        // `Connection: close` makes unambiguous.
        loop {
            let read = stream.read(&mut chunk).map_err(|error| {
                ConnectError::retryable(format!("reading the response body: {error}"))
            })?;
            if read == 0 {
                break;
            }
            body.extend_from_slice(&chunk[..read]);
        }
    }

    Ok(Response {
        status,
        headers,
        body,
    })
}

/// Read until the terminating chunk arrives, appending to `body`.
fn read_chunked(stream: &mut dyn Read, body: &mut Vec<u8>) -> ConnectResult<()> {
    let mut chunk = [0u8; 8 * 1024];
    loop {
        // A complete chunked body ends with `0\r\n` and an optional trailer
        // ended by a blank line; the decoder in `decode_chunked` is the
        // authority on whether what is held is complete.
        if decode_chunked(body).is_ok() {
            return Ok(());
        }
        let read = stream.read(&mut chunk).map_err(|error| {
            ConnectError::retryable(format!("reading the response body: {error}"))
        })?;
        if read == 0 {
            return Ok(());
        }
        body.extend_from_slice(&chunk[..read]);
    }
}

/// Remove the chunk framing from a body.
fn decode_chunked(encoded: &[u8]) -> ConnectResult<Vec<u8>> {
    let mut out = Vec::with_capacity(encoded.len());
    let mut at = 0usize;
    loop {
        let Some(line_end) = find(&encoded[at..], b"\r\n").map(|end| at + end) else {
            return Err(ConnectError::retryable("a chunk header is incomplete"));
        };
        let size_text = String::from_utf8_lossy(&encoded[at..line_end]);
        // A chunk size may carry extensions after `;`.
        let size_text = size_text.split(';').next().unwrap_or_default().trim();
        let size = usize::from_str_radix(size_text, 16).map_err(|_| {
            ConnectError::permanent(format!("`{size_text}` is not a chunk size"))
        })?;
        at = line_end + 2;
        if size == 0 {
            // The trailer, if any, ends at a blank line.
            return Ok(out);
        }
        if at + size > encoded.len() {
            return Err(ConnectError::retryable("a chunk is incomplete"));
        }
        out.extend_from_slice(&encoded[at..at + size]);
        at += size + 2; // the chunk's own trailing CRLF
    }
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_url_is_split_into_where_and_what() {
        let plain = endpoint("http://127.0.0.1:9000/lake/a.parquet?x=1").unwrap();
        assert!(!plain.secure);
        assert_eq!(plain.host, "127.0.0.1");
        assert_eq!(plain.port, 9000);
        assert_eq!(plain.target, "/lake/a.parquet?x=1");

        let secure = endpoint("https://bucket.s3.amazonaws.com").unwrap();
        assert!(secure.secure);
        assert_eq!(secure.port, 443);
        assert_eq!(secure.target, "/");
    }

    #[test]
    fn a_chunked_body_loses_its_framing() {
        let encoded = b"5\r\nhello\r\n6\r\n world\r\n0\r\n\r\n";
        assert_eq!(decode_chunked(encoded).unwrap(), b"hello world");
        // A body that stops mid-chunk is reported as incomplete rather than
        // silently answering the part that arrived.
        assert!(decode_chunked(b"5\r\nhel").is_err());
    }

    #[test]
    fn the_host_header_carries_a_non_default_port() {
        let request = Request {
            method: "GET",
            url: "http://127.0.0.1:9000/x",
            headers: Vec::new(),
            body: b"",
        };
        let target = endpoint(request.url).unwrap();
        let head = String::from_utf8(request_head(&request, &target)).unwrap();
        assert!(head.contains("Host: 127.0.0.1:9000\r\n"), "{head}");
        assert!(head.contains("Content-Length: 0\r\n"), "{head}");
    }
}
