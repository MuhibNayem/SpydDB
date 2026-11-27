//! Bounded outbound HTTP/1.1 (+ rustls HTTPS) and TCP client shared by
//! synthetic checks, distributed cluster scatter/gather/CCR, and alert webhooks.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::time::{Duration, Instant};

use rustls::pki_types::ServerName;
use rustls::{ClientConnection, StreamOwned};

pub(crate) use crate::outbound_policy::{AddressPolicy, OutboundOptions, OutboundTls};
use spyd_core::{SpydError, SpydResult};

const MAX_HEADER_BYTES: usize = 16 * 1024;
const MAX_OUTBOUND_BODY_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone)]
pub(crate) struct OutboundEndpoint {
    pub(crate) secure: bool,
    pub(crate) host: String,
    pub(crate) port: u16,
    pub(crate) path: String,
    pub(crate) authority: String,
}

impl OutboundEndpoint {
    pub(crate) fn parse(url: &str) -> SpydResult<Self> {
        let (secure, rest) = if let Some(rest) = url.strip_prefix("https://") {
            (true, rest)
        } else if let Some(rest) = url.strip_prefix("http://") {
            (false, rest)
        } else {
            return Err(SpydError::InvalidArgument(
                "URL must begin with http:// or https://".to_owned(),
            ));
        };
        if rest.is_empty() {
            return Err(SpydError::InvalidArgument(
                "URL is missing a host".to_owned(),
            ));
        }
        let (authority, path) = match rest.find('/') {
            Some(idx) => (&rest[..idx], &rest[idx..]),
            None => (rest, "/"),
        };
        if authority.contains('@') {
            return Err(SpydError::InvalidArgument(
                "URL may not contain embedded userinfo".to_owned(),
            ));
        }
        let (host, port) = match authority.rsplit_once(':') {
            Some((h, p)) if !h.starts_with('[') || h.ends_with(']') => {
                let port = p.parse::<u16>().map_err(|_| {
                    SpydError::InvalidArgument("URL port must be a valid u16".to_owned())
                })?;
                (h, port)
            }
            _ => (authority, if secure { 443 } else { 80 }),
        };
        let host = host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .to_owned();
        if host.is_empty() || host.len() > 253 {
            return Err(SpydError::InvalidArgument(
                "URL host is empty or too long".to_owned(),
            ));
        }
        if host.contains(|c: char| c.is_control() || c.is_whitespace() || c == '/')
            || path.contains(|c: char| c.is_control())
            || path.len() > 4096
        {
            return Err(SpydError::InvalidArgument(
                "URL contains invalid control or whitespace characters".to_owned(),
            ));
        }
        let authority = if (secure && port == 443) || (!secure && port == 80) {
            host.clone()
        } else if host.contains(':') {
            format!("[{host}]:{port}")
        } else {
            format!("{host}:{port}")
        };
        Ok(Self {
            secure,
            host,
            port,
            path: path.to_owned(),
            authority,
        })
    }
}

#[derive(Debug, Clone)]
pub(crate) struct OutboundResponse {
    pub(crate) status: u16,
    pub(crate) body: Vec<u8>,
    /// The response `Content-Type`, when the peer sent one.
    pub(crate) content_type: Option<String>,
}

pub(crate) fn tcp_connect_probe(
    target: &str,
    timeout: Duration,
) -> std::result::Result<(), String> {
    let deadline = Instant::now() + timeout;
    let mut last_err = String::from("target resolves to no socket addresses");
    let addrs = target
        .to_socket_addrs()
        .map_err(|e| format!("failed to resolve `{target}`: {e}"))?;
    for addr in addrs {
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Err("TCP connect deadline elapsed".to_owned());
        }
        match TcpStream::connect_timeout(&addr, rem) {
            Ok(_) => return Ok(()),
            Err(e) => last_err = e.to_string(),
        }
    }
    Err(last_err)
}

pub(crate) fn send_http(
    url: &str,
    method: &str,
    headers: &[(&str, &str)],
    body: Option<&[u8]>,
    timeout: Duration,
) -> std::result::Result<OutboundResponse, String> {
    send_http_with(
        url,
        method,
        headers,
        body,
        timeout,
        &OutboundOptions::default(),
    )
}

/// [`send_http`] with a TLS trust policy and an address policy, for calls to
/// configured peers (cluster links) rather than arbitrary user URLs.
pub(crate) fn send_http_with(
    url: &str,
    method: &str,
    headers: &[(&str, &str)],
    body: Option<&[u8]>,
    timeout: Duration,
    options: &OutboundOptions,
) -> std::result::Result<OutboundResponse, String> {
    let endpoint = OutboundEndpoint::parse(url).map_err(|e| e.to_string())?;
    let deadline = Instant::now() + timeout;
    let stream = connect_policy(&endpoint.host, endpoint.port, deadline, &options.addresses)?;
    configure_socket(&stream, deadline);

    let mut head = String::with_capacity(256 + headers.len() * 48);
    head.push_str(method);
    head.push(' ');
    head.push_str(&endpoint.path);
    head.push_str(" HTTP/1.1\r\nHost: ");
    head.push_str(&endpoint.authority);
    head.push_str("\r\nUser-Agent: spyddb/0.1\r\nConnection: close\r\n");
    for (k, v) in headers {
        if k.contains(['\r', '\n', ':']) || v.contains(['\r', '\n']) {
            return Err("header contains illegal CR/LF".to_owned());
        }
        head.push_str(k);
        head.push_str(": ");
        head.push_str(v);
        head.push_str("\r\n");
    }
    if let Some(b) = body {
        head.push_str("Content-Length: ");
        head.push_str(&b.len().to_string());
        head.push_str("\r\n");
    }
    head.push_str("\r\n");

    let mut wire = head.into_bytes();
    if let Some(b) = body {
        if wire.len().saturating_add(b.len()) > MAX_OUTBOUND_BODY_BYTES {
            return Err("outbound HTTP request body exceeds limit".to_owned());
        }
        wire.extend_from_slice(b);
    }

    if endpoint.secure {
        let config = options.tls.client_config()?;
        let server_name = ServerName::try_from(endpoint.host.clone())
            .map_err(|_| "invalid TLS server name".to_owned())?;
        let conn = ClientConnection::new(config, server_name)
            .map_err(|e| format!("TLS setup failed: {e}"))?;
        let mut tls_stream = StreamOwned::new(conn, stream);
        write_all_deadline(&mut tls_stream, &wire, deadline)?;
        let resp = read_http_response(&mut tls_stream, deadline)?;
        tls_stream.conn.send_close_notify();
        Ok(resp)
    } else {
        let mut stream = stream;
        write_all_deadline(&mut stream, &wire, deadline)?;
        read_http_response(&mut stream, deadline)
    }
}

/// Resolve, check every resolved address against `policy`, then connect to
/// exactly those addresses. Checking after resolution (not the host name)
/// is what stops DNS rebinding from steering a call to a blocked address.
pub(crate) fn connect_policy(
    host: &str,
    port: u16,
    deadline: Instant,
    policy: &AddressPolicy,
) -> std::result::Result<TcpStream, String> {
    let addrs: Vec<SocketAddr> = (host, port)
        .to_socket_addrs()
        .map_err(|e| format!("host resolution failed: {e}"))?
        .collect();
    if addrs.is_empty() {
        return Err("host resolved to no socket addresses".to_owned());
    }
    for addr in &addrs {
        policy.check(addr.ip())?;
    }
    connect_addrs(addrs, deadline)
}

pub(crate) fn connect_addrs(
    addrs: Vec<SocketAddr>,
    deadline: Instant,
) -> std::result::Result<TcpStream, String> {
    let mut last_err = String::from("connect failed");
    for addr in addrs {
        let rem = deadline.saturating_duration_since(Instant::now());
        if rem.is_zero() {
            return Err("connect deadline elapsed".to_owned());
        }
        match TcpStream::connect_timeout(&addr, rem) {
            Ok(s) => return Ok(s),
            Err(e) => last_err = e.to_string(),
        }
    }
    Err(last_err)
}

fn configure_socket(stream: &TcpStream, deadline: Instant) {
    let rem = deadline
        .saturating_duration_since(Instant::now())
        .max(Duration::from_millis(50));
    let _ = stream.set_read_timeout(Some(rem));
    let _ = stream.set_write_timeout(Some(rem));
    let _ = stream.set_nodelay(true);
}

fn write_all_deadline<W: Write>(
    writer: &mut W,
    mut data: &[u8],
    deadline: Instant,
) -> std::result::Result<(), String> {
    while !data.is_empty() {
        if Instant::now() >= deadline {
            return Err("outbound write timed out".to_owned());
        }
        match writer.write(data) {
            Ok(0) => return Err("peer closed connection during write".to_owned()),
            Ok(n) => data = &data[n..],
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            Err(e) => return Err(format!("outbound write failed: {e}")),
        }
    }
    writer
        .flush()
        .map_err(|e| format!("outbound flush failed: {e}"))
}

fn read_http_response<R: Read>(
    reader: &mut R,
    deadline: Instant,
) -> std::result::Result<OutboundResponse, String> {
    let mut buf = Vec::with_capacity(4096);
    let mut chunk = [0u8; 4096];
    let header_end;
    loop {
        if Instant::now() >= deadline {
            return Err("response headers timed out".to_owned());
        }
        match reader.read(&mut chunk) {
            Ok(0) => return Err("peer closed before HTTP response headers finished".to_owned()),
            Ok(n) => {
                buf.extend_from_slice(&chunk[..n]);
                if let Some(pos) = find_double_crlf(&buf) {
                    header_end = pos;
                    break;
                }
                if buf.len() > MAX_HEADER_BYTES {
                    return Err("response headers exceeded 16 KiB".to_owned());
                }
            }
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) => {}
            Err(e) => return Err(format!("read failed: {e}")),
        }
    }

    let header_str = std::str::from_utf8(&buf[..header_end])
        .map_err(|_| "response headers are not valid UTF-8".to_owned())?;
    let mut lines = header_str.split("\r\n");
    let status_line = lines
        .next()
        .ok_or_else(|| "missing HTTP status line".to_owned())?;
    let status = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse::<u16>().ok())
        .ok_or_else(|| format!("malformed HTTP status line `{status_line}`"))?;

    let mut content_length: Option<usize> = None;
    let mut chunked = false;
    let mut content_type: Option<String> = None;
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            let key = k.trim();
            let val = v.trim();
            if key.eq_ignore_ascii_case("content-type") && val.len() <= 256 {
                content_type = Some(val.to_owned());
            } else if key.eq_ignore_ascii_case("content-length") {
                content_length = val.parse::<usize>().ok();
            } else if key.eq_ignore_ascii_case("transfer-encoding")
                && val.to_ascii_lowercase().contains("chunked")
            {
                chunked = true;
            }
        }
    }

    let mut body = buf.split_off(header_end + 4);
    if let Some(len) = content_length {
        if len > MAX_OUTBOUND_BODY_BYTES {
            return Err("response Content-Length exceeds 16 MiB bound".to_owned());
        }
        while body.len() < len {
            if Instant::now() >= deadline {
                return Err("response body timed out".to_owned());
            }
            match reader.read(&mut chunk) {
                Ok(0) => return Err("unexpected EOF reading response body".to_owned()),
                Ok(n) => body.extend_from_slice(&chunk[..n]),
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) => {}
                Err(e) => return Err(format!("read failed: {e}")),
            }
        }
        body.truncate(len);
    } else {
        loop {
            if Instant::now() >= deadline {
                return Err("response body timed out".to_owned());
            }
            match reader.read(&mut chunk) {
                Ok(0) => break,
                Ok(n) => {
                    if body.len().saturating_add(n) > MAX_OUTBOUND_BODY_BYTES {
                        return Err("response body exceeded 16 MiB bound".to_owned());
                    }
                    body.extend_from_slice(&chunk[..n]);
                }
                Err(e)
                    if matches!(
                        e.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) => {}
                Err(e) => return Err(format!("read failed: {e}")),
            }
        }
    }

    if chunked {
        body = decode_chunked(&body)?;
    }

    Ok(OutboundResponse {
        status,
        body,
        content_type,
    })
}

fn find_double_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

fn decode_chunked(mut src: &[u8]) -> std::result::Result<Vec<u8>, String> {
    let mut out = Vec::new();
    while let Some(pos) = src.windows(2).position(|w| w == b"\r\n") {
        let size_str = std::str::from_utf8(&src[..pos])
            .map_err(|_| "invalid chunked encoding header".to_owned())?
            .split(';')
            .next()
            .unwrap_or("")
            .trim();
        let size = usize::from_str_radix(size_str, 16)
            .map_err(|_| "invalid chunked encoding size".to_owned())?;
        src = &src[pos + 2..];
        if size == 0 {
            break;
        }
        if src.len() < size + 2 {
            return Err("truncated chunked response".to_owned());
        }
        out.extend_from_slice(&src[..size]);
        src = &src[size + 2..];
        if out.len() > MAX_OUTBOUND_BODY_BYTES {
            return Err("chunked body exceeds bound".to_owned());
        }
    }
    Ok(out)
}
