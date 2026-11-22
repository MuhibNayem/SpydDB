//! A small SonicWire client for scripts and the command-line interface.
//!
//! The client speaks the same framed protocol as the server, authenticates
//! before it sends SQL, and can verify a TLS server against a supplied CA.
//! It deliberately keeps no hidden global state: one [`Client`] owns one TCP
//! connection, so a caller that needs a pool creates several clients.

pub mod export;
pub mod sql_dump;

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use parking_lot::Mutex;

use rustls::pki_types::pem::PemObject;
use rustls::{ClientConnection, RootCertStore, StreamOwned};
use sonic_core::types::datum::Value;
use sonic_core::{SonicError, SonicResult};
use sonic_server::protocol::{
    Column, Request, Response, decode_response, encode_request, read_frame, write_frame,
};

enum Transport {
    Plain(TcpStream),
    Tls(Box<StreamOwned<ClientConnection, TcpStream>>),
}

impl Read for Transport {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Transport::Plain(stream) => stream.read(buffer),
            Transport::Tls(stream) => stream.read(buffer),
        }
    }
}

impl Write for Transport {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        match self {
            Transport::Plain(stream) => stream.write(buffer),
            Transport::Tls(stream) => stream.write(buffer),
        }
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            Transport::Plain(stream) => stream.flush(),
            Transport::Tls(stream) => stream.flush(),
        }
    }
}

/// One authenticated connection.
pub struct Client {
    stream: Transport,
    next_id: AtomicU64,
    maximum_frame_bytes: usize,
}

/// A stable connection string:
///
/// `sonicwire://host:port?token_env=SONIC_TOKEN&ca=/path/ca.pem&server_name=db.internal`
///
/// A literal token can be supplied with `token`, but environment indirection
/// is preferred because command-line arguments and shell history leak.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectionOptions {
    pub address: String,
    pub token: String,
    pub ca: Option<PathBuf>,
    pub server_name: Option<String>,
}

impl ConnectionOptions {
    /// Parse a SonicWire connection string.
    pub fn parse(input: &str) -> SonicResult<ConnectionOptions> {
        let Some(rest) = input.strip_prefix("sonicwire://") else {
            return Err(SonicError::InvalidArgument(
                "a SonicWire URL must start with sonicwire://".to_owned(),
            ));
        };
        let (authority, query) = rest.split_once('?').unwrap_or((rest, ""));
        if authority.is_empty() {
            return Err(SonicError::InvalidArgument(
                "a SonicWire URL needs a host and port".to_owned(),
            ));
        }
        let mut token = None;
        let mut token_env = None;
        let mut ca = None;
        let mut server_name = None;
        for pair in query.split('&').filter(|pair| !pair.is_empty()) {
            let (key, value) = pair.split_once('=').ok_or_else(|| {
                SonicError::InvalidArgument(format!("the connection parameter `{pair}` is invalid"))
            })?;
            let value = percent_decode(value)?;
            match key {
                "token" => token = Some(value),
                "token_env" => token_env = Some(value),
                "ca" => ca = Some(PathBuf::from(value)),
                "server_name" => server_name = Some(value),
                other => {
                    return Err(SonicError::InvalidArgument(format!(
                        "the connection parameter `{other}` is not known"
                    )));
                }
            }
        }
        let token = match (token, token_env) {
            (Some(token), None) => token,
            (None, Some(variable)) => std::env::var(&variable).map_err(|_| {
                SonicError::InvalidArgument(format!(
                    "the token environment variable `{variable}` is not set"
                ))
            })?,
            (None, None) => {
                return Err(SonicError::InvalidArgument(
                    "the connection string needs token or token_env".to_owned(),
                ));
            }
            (Some(_), Some(_)) => {
                return Err(SonicError::InvalidArgument(
                    "the connection string supplies both token and token_env".to_owned(),
                ));
            }
        };
        Ok(ConnectionOptions {
            address: authority.to_owned(),
            token,
            ca,
            server_name,
        })
    }

    /// Open a client from these options.
    pub fn connect(&self) -> SonicResult<Client> {
        Client::connect(
            &self.address,
            &self.token,
            self.ca.as_deref(),
            self.server_name.as_deref(),
        )
    }
}

fn percent_decode(input: &str) -> SonicResult<String> {
    let mut bytes = Vec::with_capacity(input.len());
    let mut characters = input.bytes();
    while let Some(byte) = characters.next() {
        if byte == b'%' {
            let high = characters.next().ok_or_else(|| {
                SonicError::InvalidArgument("a percent escape is incomplete".to_owned())
            })?;
            let low = characters.next().ok_or_else(|| {
                SonicError::InvalidArgument("a percent escape is incomplete".to_owned())
            })?;
            let value = hex(high)? * 16 + hex(low)?;
            bytes.push(value);
        } else {
            bytes.push(byte);
        }
    }
    String::from_utf8(bytes).map_err(|_| {
        SonicError::InvalidArgument("a connection parameter is not valid UTF-8".to_owned())
    })
}

fn hex(byte: u8) -> SonicResult<u8> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err(SonicError::InvalidArgument(
            "a percent escape is not hexadecimal".to_owned(),
        )),
    }
}

/// A small thread-safe pool of authenticated clients.
pub struct ClientPool {
    options: ConnectionOptions,
    idle: Mutex<Vec<Client>>,
    maximum_idle: usize,
}

impl ClientPool {
    /// Create a pool. Connections are opened lazily.
    pub fn new(options: ConnectionOptions, maximum_idle: usize) -> ClientPool {
        ClientPool {
            options,
            idle: Mutex::new(Vec::new()),
            maximum_idle,
        }
    }

    /// Borrow a client, opening one if the pool is empty.
    pub fn checkout(&self) -> SonicResult<PooledClient<'_>> {
        let client = self
            .idle
            .lock()
            .pop()
            .map_or_else(|| self.options.connect(), Ok)?;
        Ok(PooledClient {
            pool: self,
            client: Some(client),
        })
    }

    fn give_back(&self, client: Client) {
        let mut idle = self.idle.lock();
        if idle.len() < self.maximum_idle {
            idle.push(client);
        }
    }
}

/// A checked-out client that returns to its pool on drop.
pub struct PooledClient<'a> {
    pool: &'a ClientPool,
    client: Option<Client>,
}

impl PooledClient<'_> {
    /// The underlying client.
    pub fn client(&mut self) -> &mut Client {
        self.client.as_mut().expect("a checked-out client exists")
    }
}

impl Drop for PooledClient<'_> {
    fn drop(&mut self) {
        if let Some(client) = self.client.take() {
            self.pool.give_back(client);
        }
    }
}

/// A successful statement response.
#[derive(Debug, Clone, PartialEq)]
pub struct Outcome {
    pub columns: Vec<Column>,
    pub rows: Vec<Vec<Value>>,
    pub affected: u64,
    pub message: Option<String>,
}

impl Client {
    /// Connect to `address`, verify TLS if a CA is supplied, and authenticate.
    ///
    /// The token is sent only after the TCP/TLS connection is established. A
    /// failed authentication is an error, never a usable connection.
    pub fn connect(
        address: &str,
        token: &str,
        ca: Option<&Path>,
        server_name: Option<&str>,
    ) -> SonicResult<Client> {
        let address: SocketAddr = address
            .to_socket_addrs()
            .map_err(|error| {
                SonicError::InvalidArgument(format!("the server address is invalid: {error}"))
            })?
            .next()
            .ok_or_else(|| {
                SonicError::InvalidArgument("the server address resolves to nothing".to_owned())
            })?;
        let stream = TcpStream::connect(address).map_err(SonicError::Io)?;
        stream.set_read_timeout(Some(Duration::from_secs(30)))?;
        stream.set_write_timeout(Some(Duration::from_secs(30)))?;
        let stream = match ca {
            Some(ca) => {
                let name = server_name.ok_or_else(|| {
                    SonicError::InvalidArgument(
                        "TLS needs a server name for certificate verification".to_owned(),
                    )
                })?;
                let mut roots = RootCertStore::empty();
                for certificate in
                    rustls::pki_types::CertificateDer::pem_file_iter(ca).map_err(|error| {
                        SonicError::InvalidArgument(format!(
                            "the CA certificate cannot be read: {error}"
                        ))
                    })?
                {
                    roots
                        .add(certificate.map_err(|error| {
                            SonicError::InvalidArgument(format!(
                                "the CA certificate is invalid: {error}"
                            ))
                        })?)
                        .map_err(|error| {
                            SonicError::InvalidArgument(format!(
                                "the CA certificate cannot be trusted: {error}"
                            ))
                        })?;
                }
                let configuration = rustls::ClientConfig::builder()
                    .with_root_certificates(roots)
                    .with_no_client_auth();
                let server_name = rustls::pki_types::ServerName::try_from(name.to_owned())
                    .map_err(|error| {
                        SonicError::InvalidArgument(format!("the server name is invalid: {error}"))
                    })?;
                let connection =
                    ClientConnection::new(std::sync::Arc::new(configuration), server_name)
                        .map_err(|error| {
                            SonicError::InvalidArgument(format!(
                                "the TLS client cannot be built: {error}"
                            ))
                        })?;
                Transport::Tls(Box::new(StreamOwned::new(connection, stream)))
            }
            None => Transport::Plain(stream),
        };
        let mut client = Client {
            stream,
            next_id: AtomicU64::new(1),
            maximum_frame_bytes: 8 * 1024 * 1024,
        };
        client.send(&Request::Authenticate {
            token: token.to_owned(),
        })?;
        match client.receive()? {
            Response::Authenticated { .. } => Ok(client),
            Response::Error { message, .. } => Err(SonicError::Security(
                sonic_core::error::SecurityError::AuthenticationFailed(message),
            )),
            other => Err(SonicError::Internal(format!(
                "the server returned an unexpected authentication response: {other:?}"
            ))),
        }
    }

    /// Run one statement and return its result.
    pub fn execute(&mut self, sql: &str) -> SonicResult<Outcome> {
        self.execute_with(sql, &[])
    }

    /// Run one statement with numbered parameters.
    pub fn execute_with(&mut self, sql: &str, parameters: &[Value]) -> SonicResult<Outcome> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        self.send(&Request::Query {
            id,
            sql: sql.to_owned(),
            parameters: parameters.to_vec(),
        })?;
        match self.receive()? {
            Response::Result {
                columns,
                rows,
                affected,
                message,
                ..
            } => Ok(Outcome {
                columns,
                rows,
                affected,
                message,
            }),
            Response::Error { message, .. } => Err(SonicError::Query(
                sonic_core::error::QueryError::Execution(message),
            )),
            other => Err(SonicError::Internal(format!(
                "the server returned an unexpected query response: {other:?}"
            ))),
        }
    }

    fn send(&mut self, request: &Request) -> SonicResult<()> {
        let body = encode_request(request).map_err(|error| {
            SonicError::InvalidArgument(format!("the request cannot be encoded: {error}"))
        })?;
        write_frame(&mut self.stream, &body).map_err(SonicError::Io)
    }

    fn receive(&mut self) -> SonicResult<Response> {
        let body =
            read_frame(&mut self.stream, self.maximum_frame_bytes).map_err(SonicError::Io)?;
        decode_response(&body).map_err(|error| {
            SonicError::Internal(format!(
                "the server response is not valid SonicWire: {error}"
            ))
        })
    }
}
