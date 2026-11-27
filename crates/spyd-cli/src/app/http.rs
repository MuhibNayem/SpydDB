//! A small, strict HTTP/1.1 client for the server's JSON API.
//!
//! One request per connection, `Content-Length` framing both ways (the server
//! refuses `Transfer-Encoding`), TLS through [`crate::tls`], and a bearer
//! token plus the selected database on every request.

use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::time::Duration;

use rustls::{ClientConnection, StreamOwned};
use serde_json::Value as JsonValue;

use super::error::{CliError, CliResult};
use crate::tls::TlsSettings;

/// Where an HTTP API lives and how to reach it.
#[derive(Clone)]
pub struct HttpEndpoint {
    secure: bool,
    host: String,
    port: u16,
    tls: Option<Arc<rustls::ClientConfig>>,
    server_name: Option<rustls::pki_types::ServerName<'static>>,
    pub token: Option<String>,
    pub database: Option<String>,
    pub timeout: Duration,
}

impl std::fmt::Debug for HttpEndpoint {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "{}://{}:{}",
            if self.secure { "https" } else { "http" },
            self.host,
            self.port
        )
    }
}

/// An HTTP answer.
#[derive(Debug, Clone)]
pub struct HttpReply {
    pub status: u16,
    pub body: Vec<u8>,
}

impl HttpReply {
    /// The body as JSON (`null` for an empty body).
    pub fn json(&self) -> CliResult<JsonValue> {
        if self.body.is_empty() {
            return Ok(JsonValue::Null);
        }
        serde_json::from_slice(&self.body).map_err(|error| {
            CliError::Other(format!(
                "the server answered HTTP {} with a body that is not JSON: {error}",
                self.status
            ))
        })
    }

    /// The JSON body of a success, or the server's error as a [`CliError`].
    pub fn into_json(self) -> CliResult<JsonValue> {
        if self.status < 400 {
            return self.json();
        }
        let body = self.json().unwrap_or(JsonValue::Null);
        let error = &body["error"];
        let code = error["code"].as_str().unwrap_or("error").to_owned();
        let message = error["message"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| String::from_utf8_lossy(&self.body).into_owned());
        Err(CliError::from_status(self.status, code, message))
    }
}

impl HttpEndpoint {
    /// Parse `http://host:port` or `https://host:port` (a path is not allowed).
    pub fn parse(url: &str, tls: &TlsSettings, timeout: Duration) -> CliResult<HttpEndpoint> {
        let (secure, rest) = if let Some(rest) = url.strip_prefix("https://") {
            (true, rest)
        } else if let Some(rest) = url.strip_prefix("http://") {
            (false, rest)
        } else {
            return Err(CliError::Usage(format!(
                "`{url}` is not an HTTP URL; use http://host:port or https://host:port"
            )));
        };
        let authority = rest.trim_end_matches('/');
        if authority.contains('/') {
            return Err(CliError::Usage(format!(
                "`{url}` has a path; give only the scheme, host and port"
            )));
        }
        let (host, port) = match authority.rsplit_once(':') {
            Some((host, port)) if !host.ends_with(']') || authority.starts_with('[') => {
                let port = port
                    .parse()
                    .map_err(|_| CliError::Usage(format!("`{port}` is not a port")))?;
                (
                    host.trim_start_matches('[')
                        .trim_end_matches(']')
                        .to_owned(),
                    port,
                )
            }
            _ => (authority.to_owned(), if secure { 443 } else { 80 }),
        };
        let (config, name) = if secure {
            (
                Some(tls.client_config().map_err(CliError::from_spyd)?),
                Some(tls.verified_name(&host).map_err(CliError::from_spyd)?),
            )
        } else {
            (None, None)
        };
        Ok(HttpEndpoint {
            secure,
            host,
            port,
            tls: config,
            server_name: name,
            token: None,
            database: None,
            timeout,
        })
    }

    /// `METHOD path` with an optional JSON body.
    pub fn call(&self, method: &str, path: &str, body: Option<&JsonValue>) -> CliResult<HttpReply> {
        let payload = match body {
            Some(value) => serde_json::to_vec(value).map_err(|error| {
                CliError::Other(format!("the request cannot be encoded: {error}"))
            })?,
            None => Vec::new(),
        };
        self.raw(method, path, body.map(|_| "application/json"), &payload)
    }

    /// `METHOD path` with a raw body of `content_type`.
    pub fn raw(
        &self,
        method: &str,
        path: &str,
        content_type: Option<&str>,
        payload: &[u8],
    ) -> CliResult<HttpReply> {
        let mut head = format!(
            "{method} {path} HTTP/1.1\r\nHost: {}:{}\r\nConnection: close\r\nAccept: application/json\r\nUser-Agent: spyd-cli/{}\r\n",
            self.host,
            self.port,
            env!("CARGO_PKG_VERSION")
        );
        if let Some(token) = &self.token {
            head.push_str(&format!("Authorization: Bearer {token}\r\n"));
        }
        if let Some(database) = &self.database {
            head.push_str(&format!("x-spyd-database: {database}\r\n"));
        }
        if let Some(content_type) = content_type {
            head.push_str(&format!("Content-Type: {content_type}\r\n"));
        }
        if content_type.is_some() || !payload.is_empty() {
            head.push_str(&format!("Content-Length: {}\r\n", payload.len()));
        }
        head.push_str("\r\n");
        let address = (self.host.as_str(), self.port)
            .to_socket_addrs()
            .map_err(|error| CliError::Connection(format!("{}:{}: {error}", self.host, self.port)))?
            .next()
            .ok_or_else(|| CliError::Connection(format!("{} resolves to nothing", self.host)))?;
        let socket = TcpStream::connect_timeout(&address, self.timeout)
            .map_err(|error| CliError::Connection(format!("{address}: {error}")))?;
        socket.set_read_timeout(Some(self.timeout)).ok();
        socket.set_write_timeout(Some(self.timeout)).ok();
        socket.set_nodelay(true).ok();
        let raw = match (&self.tls, &self.server_name) {
            (Some(config), Some(name)) => {
                let connection = ClientConnection::new(Arc::clone(config), name.clone())
                    .map_err(|error| CliError::Connection(format!("TLS: {error}")))?;
                let mut stream = StreamOwned::new(connection, socket);
                exchange(&mut stream, head.as_bytes(), payload)?
            }
            _ => {
                let mut stream = socket;
                exchange(&mut stream, head.as_bytes(), payload)?
            }
        };
        parse_reply(&raw)
    }
}

fn exchange(stream: &mut impl ReadWrite, head: &[u8], payload: &[u8]) -> CliResult<Vec<u8>> {
    let failed = |error: std::io::Error| CliError::Connection(error.to_string());
    stream.write_all(head).map_err(failed)?;
    stream.write_all(payload).map_err(failed)?;
    stream.flush().map_err(failed)?;
    let mut raw = Vec::new();
    match stream.read_to_end(&mut raw) {
        Ok(_) => Ok(raw),
        // A TLS peer that closes without close_notify after a complete
        // answer is accepted; the answer is checked against its length.
        Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof && !raw.is_empty() => {
            Ok(raw)
        }
        Err(error) => Err(failed(error)),
    }
}

trait ReadWrite: Read + Write {}
impl<T: Read + Write> ReadWrite for T {}

fn parse_reply(raw: &[u8]) -> CliResult<HttpReply> {
    let split = raw
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .ok_or_else(|| CliError::Connection("the server closed before answering".to_owned()))?;
    let head = String::from_utf8_lossy(&raw[..split]);
    let mut lines = head.split("\r\n");
    let status = lines
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse().ok())
        .ok_or_else(|| CliError::Connection("the server answer has no status line".to_owned()))?;
    let length = lines
        .filter_map(|line| line.split_once(':'))
        .find(|(name, _)| name.trim().eq_ignore_ascii_case("content-length"))
        .and_then(|(_, value)| value.trim().parse::<usize>().ok());
    let mut body = raw[split + 4..].to_vec();
    if let Some(length) = length {
        if body.len() < length {
            return Err(CliError::Connection(format!(
                "the answer was cut short ({} of {length} bytes)",
                body.len()
            )));
        }
        body.truncate(length);
    }
    Ok(HttpReply { status, body })
}
