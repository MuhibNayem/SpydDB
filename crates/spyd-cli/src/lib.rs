//! A small SpydWire client for scripts and the command-line interface.
//!
//! The client speaks the same framed protocol as the server, authenticates
//! before it sends SQL, and can verify a TLS server against a supplied CA.
//! It deliberately keeps no hidden global state: one [`Client`] owns one TCP
//! connection, so a caller that needs a pool creates several clients.

pub mod export;
pub mod sql_dump;

use std::io::BufReader;
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use parking_lot::Mutex;

use rustls::pki_types::pem::PemObject;
use rustls::{ClientConnection, RootCertStore, StreamOwned};
use spyd_core::types::datum::Value;
use spyd_core::{SpydError, SpydResult};
use spyd_server::protocol::{
    Column, Request, Response, WireFormat, decode_response, decode_response_v2, encode_request_v2,
    read_frame_versioned, write_frame_v2,
};

enum Transport {
    Plain(BufReader<TcpStream>),
    Tls(Box<BufReader<StreamOwned<ClientConnection, TcpStream>>>),
}

impl Transport {
    fn write_v2(&mut self, body: &[u8]) -> std::io::Result<()> {
        match self {
            Transport::Plain(reader) => write_frame_v2(reader.get_mut(), body),
            Transport::Tls(reader) => write_frame_v2(reader.get_mut(), body),
        }
    }

    fn read_frame(&mut self, maximum: usize) -> std::io::Result<(WireFormat, Vec<u8>)> {
        match self {
            Transport::Plain(reader) => read_frame_versioned(reader, maximum),
            Transport::Tls(reader) => read_frame_versioned(&mut **reader, maximum),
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
/// `spydwire://host:port?token_env=SPYD_TOKEN&ca=/path/ca.pem&server_name=db.internal`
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
    /// Parse a SpydWire connection string.
    pub fn parse(input: &str) -> SpydResult<ConnectionOptions> {
        let Some(rest) = input.strip_prefix("spydwire://") else {
            return Err(SpydError::InvalidArgument(
                "a SpydWire URL must start with spydwire://".to_owned(),
            ));
        };
        let (authority, query) = rest.split_once('?').unwrap_or((rest, ""));
        if authority.is_empty() {
            return Err(SpydError::InvalidArgument(
                "a SpydWire URL needs a host and port".to_owned(),
            ));
        }
        let mut token = None;
        let mut token_env = None;
        let mut ca = None;
        let mut server_name = None;
        for pair in query.split('&').filter(|pair| !pair.is_empty()) {
            let (key, value) = pair.split_once('=').ok_or_else(|| {
                SpydError::InvalidArgument(format!("the connection parameter `{pair}` is invalid"))
            })?;
            let value = percent_decode(value)?;
            match key {
                "token" => token = Some(value),
                "token_env" => token_env = Some(value),
                "ca" => ca = Some(PathBuf::from(value)),
                "server_name" => server_name = Some(value),
                other => {
                    return Err(SpydError::InvalidArgument(format!(
                        "the connection parameter `{other}` is not known"
                    )));
                }
            }
        }
        let token = match (token, token_env) {
            (Some(token), None) => token,
            (None, Some(variable)) => std::env::var(&variable).map_err(|_| {
                SpydError::InvalidArgument(format!(
                    "the token environment variable `{variable}` is not set"
                ))
            })?,
            (None, None) => {
                return Err(SpydError::InvalidArgument(
                    "the connection string needs token or token_env".to_owned(),
                ));
            }
            (Some(_), Some(_)) => {
                return Err(SpydError::InvalidArgument(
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
    pub fn connect(&self) -> SpydResult<Client> {
        Client::connect(
            &self.address,
            &self.token,
            self.ca.as_deref(),
            self.server_name.as_deref(),
        )
    }
}

fn percent_decode(input: &str) -> SpydResult<String> {
    let mut bytes = Vec::with_capacity(input.len());
    let mut characters = input.bytes();
    while let Some(byte) = characters.next() {
        if byte == b'%' {
            let high = characters.next().ok_or_else(|| {
                SpydError::InvalidArgument("a percent escape is incomplete".to_owned())
            })?;
            let low = characters.next().ok_or_else(|| {
                SpydError::InvalidArgument("a percent escape is incomplete".to_owned())
            })?;
            let value = hex(high)? * 16 + hex(low)?;
            bytes.push(value);
        } else {
            bytes.push(byte);
        }
    }
    String::from_utf8(bytes).map_err(|_| {
        SpydError::InvalidArgument("a connection parameter is not valid UTF-8".to_owned())
    })
}

fn hex(byte: u8) -> SpydResult<u8> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => Err(SpydError::InvalidArgument(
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
    pub fn checkout(&self) -> SpydResult<PooledClient<'_>> {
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
    ) -> SpydResult<Client> {
        let address: SocketAddr = address
            .to_socket_addrs()
            .map_err(|error| {
                SpydError::InvalidArgument(format!("the server address is invalid: {error}"))
            })?
            .next()
            .ok_or_else(|| {
                SpydError::InvalidArgument("the server address resolves to nothing".to_owned())
            })?;
        let stream = TcpStream::connect(address).map_err(SpydError::Io)?;
        stream.set_nodelay(true).ok();
        stream.set_read_timeout(Some(Duration::from_secs(30)))?;
        stream.set_write_timeout(Some(Duration::from_secs(30)))?;
        let stream = match ca {
            Some(ca) => {
                let name = server_name.ok_or_else(|| {
                    SpydError::InvalidArgument(
                        "TLS needs a server name for certificate verification".to_owned(),
                    )
                })?;
                let mut roots = RootCertStore::empty();
                for certificate in
                    rustls::pki_types::CertificateDer::pem_file_iter(ca).map_err(|error| {
                        SpydError::InvalidArgument(format!(
                            "the CA certificate cannot be read: {error}"
                        ))
                    })?
                {
                    roots
                        .add(certificate.map_err(|error| {
                            SpydError::InvalidArgument(format!(
                                "the CA certificate is invalid: {error}"
                            ))
                        })?)
                        .map_err(|error| {
                            SpydError::InvalidArgument(format!(
                                "the CA certificate cannot be trusted: {error}"
                            ))
                        })?;
                }
                let configuration = rustls::ClientConfig::builder()
                    .with_root_certificates(roots)
                    .with_no_client_auth();
                let server_name = rustls::pki_types::ServerName::try_from(name.to_owned())
                    .map_err(|error| {
                        SpydError::InvalidArgument(format!("the server name is invalid: {error}"))
                    })?;
                let connection =
                    ClientConnection::new(std::sync::Arc::new(configuration), server_name)
                        .map_err(|error| {
                            SpydError::InvalidArgument(format!(
                                "the TLS client cannot be built: {error}"
                            ))
                        })?;
                Transport::Tls(Box::new(BufReader::with_capacity(
                    64 * 1024,
                    StreamOwned::new(connection, stream),
                )))
            }
            None => Transport::Plain(BufReader::with_capacity(64 * 1024, stream)),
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
            Response::Error { message, .. } => Err(SpydError::Security(
                spyd_core::error::SecurityError::AuthenticationFailed(message),
            )),
            other => Err(SpydError::Internal(format!(
                "the server returned an unexpected authentication response: {other:?}"
            ))),
        }
    }

    /// Run one statement and return its result.
    pub fn execute(&mut self, sql: &str) -> SpydResult<Outcome> {
        self.execute_with(sql, &[])
    }

    /// Run one statement with numbered parameters.
    pub fn execute_with(&mut self, sql: &str, parameters: &[Value]) -> SpydResult<Outcome> {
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
            Response::Error { message, .. } => Err(SpydError::Query(
                spyd_core::error::QueryError::Execution(message),
            )),
            other => Err(SpydError::Internal(format!(
                "the server returned an unexpected query response: {other:?}"
            ))),
        }
    }

    fn send(&mut self, request: &Request) -> SpydResult<()> {
        let body = encode_request_v2(request).map_err(|error| {
            SpydError::InvalidArgument(format!("the request cannot be encoded: {error}"))
        })?;
        self.stream.write_v2(&body).map_err(SpydError::Io)
    }

    fn receive(&mut self) -> SpydResult<Response> {
        let (format, body) = self
            .stream
            .read_frame(self.maximum_frame_bytes)
            .map_err(SpydError::Io)?;
        match format {
            WireFormat::Binary => decode_response_v2(&body).map_err(|error| {
                SpydError::Internal(format!(
                    "the server response is not valid SpydWire v2: {error}"
                ))
            }),
            WireFormat::Json => decode_response(&body).map_err(|error| {
                SpydError::Internal(format!(
                    "the server response is not valid SpydWire: {error}"
                ))
            }),
        }
    }
}
