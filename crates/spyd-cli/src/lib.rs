//! A small SpydWire client for scripts and the command-line interface.
//!
//! The client speaks the same framed protocol as the server, authenticates
//! before it sends SQL, and can verify a TLS server against a supplied CA.
//! It deliberately keeps no hidden global state: one [`Client`] owns one TCP
//! connection, so a caller that needs a pool creates several clients.

pub mod app;
pub mod export;
pub(crate) mod legacy;
pub mod sql_dump;
pub mod tls;

use std::io::BufReader;
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use parking_lot::Mutex;

use rustls::{ClientConnection, StreamOwned};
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

/// An explicit transaction request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransactionAction {
    Begin,
    Commit,
    Rollback,
}

/// A successful statement response.
#[derive(Debug, Clone, PartialEq)]
pub struct Outcome {
    pub columns: Vec<Column>,
    pub rows: Vec<Vec<Value>>,
    pub affected: u64,
    pub message: Option<String>,
}

/// How a [`Client`] proves who it is.
#[derive(Clone, PartialEq, Eq)]
pub enum WireAuth {
    /// A configured token, a minted session token, or a federated JWT.
    Token(String),
    /// SCRAM-SHA-256: the password never crosses the wire, and the server
    /// proves it knows the verifier too.
    Scram { user: String, password: String },
    /// A user and password checked by the server (a local token, a directory
    /// password, or a bearer credential). Use it over TLS only.
    Password { user: String, password: String },
}

impl std::fmt::Debug for WireAuth {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WireAuth::Token(_) => formatter.write_str("Token(<redacted>)"),
            WireAuth::Scram { user, .. } => write!(formatter, "Scram({user})"),
            WireAuth::Password { user, .. } => write!(formatter, "Password({user})"),
        }
    }
}

/// Everything needed to open a [`Client`].
#[derive(Debug, Clone)]
pub struct ConnectOptions {
    /// `host:port` of the SpydWire listener.
    pub address: String,
    pub auth: WireAuth,
    /// TLS settings; `None` is a plaintext connection.
    pub tls: Option<crate::tls::TlsSettings>,
    /// The database to select after authenticating.
    pub database: Option<String>,
    /// Read and write timeout of one exchange.
    pub timeout: Duration,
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
        let tls = match ca {
            Some(ca) => Some(crate::tls::TlsSettings {
                ca: Some(ca.to_path_buf()),
                server_name: Some(server_name.map(str::to_owned).ok_or_else(|| {
                    SpydError::InvalidArgument(
                        "TLS needs a server name for certificate verification".to_owned(),
                    )
                })?),
                ..crate::tls::TlsSettings::default()
            }),
            None => None,
        };
        Client::open(&ConnectOptions {
            address: address.to_owned(),
            auth: WireAuth::Token(token.to_owned()),
            tls,
            database: None,
            timeout: Duration::from_secs(30),
        })
    }

    /// Open, secure, authenticate, and optionally select a database.
    pub fn open(options: &ConnectOptions) -> SpydResult<Client> {
        let socket: SocketAddr = options
            .address
            .to_socket_addrs()
            .map_err(|error| {
                SpydError::InvalidArgument(format!("the server address is invalid: {error}"))
            })?
            .next()
            .ok_or_else(|| {
                SpydError::InvalidArgument("the server address resolves to nothing".to_owned())
            })?;
        let stream = TcpStream::connect_timeout(&socket, options.timeout).map_err(SpydError::Io)?;
        stream.set_nodelay(true).ok();
        stream.set_read_timeout(Some(options.timeout))?;
        stream.set_write_timeout(Some(options.timeout))?;
        let stream = match &options.tls {
            Some(tls) => {
                let host = options
                    .address
                    .rsplit_once(':')
                    .map_or(options.address.as_str(), |(host, _)| host)
                    .trim_start_matches('[')
                    .trim_end_matches(']');
                let configuration = tls.client_config()?;
                let name = tls.verified_name(host)?;
                let connection = ClientConnection::new(configuration, name).map_err(|error| {
                    SpydError::InvalidArgument(format!("the TLS client cannot be built: {error}"))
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
            maximum_frame_bytes: 64 * 1024 * 1024,
        };
        client.authenticate(&options.auth)?;
        if let Some(database) = &options.database {
            client.use_database(database)?;
        }
        Ok(client)
    }

    fn authenticate(&mut self, auth: &WireAuth) -> SpydResult<()> {
        let denied = |message: String| {
            SpydError::Security(spyd_core::error::SecurityError::AuthenticationFailed(
                message,
            ))
        };
        match auth {
            WireAuth::Token(token) => {
                self.send(&Request::Authenticate {
                    token: token.clone(),
                })?;
            }
            WireAuth::Password { user, password } => {
                self.send(&Request::AuthenticatePassword {
                    user: user.clone(),
                    password: password.clone(),
                })?;
            }
            WireAuth::Scram { user, password } => return self.scram(user, password),
        }
        match self.receive()? {
            Response::Authenticated { .. } => Ok(()),
            Response::Error { message, .. } => Err(denied(message)),
            other => Err(SpydError::Internal(format!(
                "the server returned an unexpected authentication response: {other:?}"
            ))),
        }
    }

    /// SCRAM-SHA-256 (RFC 5802/7677, no channel binding): the password stays
    /// here, and the server's final signature is checked, so a server that
    /// does not hold the verifier is detected.
    fn scram(&mut self, user: &str, password: &str) -> SpydResult<()> {
        use base64::Engine as _;
        let denied = |message: String| {
            SpydError::Security(spyd_core::error::SecurityError::AuthenticationFailed(
                message,
            ))
        };
        let mut nonce_bytes = [0u8; 18];
        getrandom::getrandom(&mut nonce_bytes)
            .map_err(|error| SpydError::Internal(format!("no SCRAM nonce: {error}")))?;
        let nonce = base64::engine::general_purpose::STANDARD.encode(nonce_bytes);
        let escaped = user.replace('=', "=3D").replace(',', "=2C");
        let client_first = format!("n={escaped},r={nonce}");
        self.send(&Request::StartScram {
            user: user.to_owned(),
            client_first: client_first.clone(),
        })?;
        let server_first = match self.receive()? {
            Response::ScramChallenge { server_first } => server_first,
            Response::Error { message, .. } => return Err(denied(message)),
            other => {
                return Err(SpydError::Internal(format!(
                    "the server answered `{other:?}` to a SCRAM start"
                )));
            }
        };
        let attribute = |name: &str| {
            server_first
                .split(',')
                .find_map(|part| part.strip_prefix(&format!("{name}=")))
                .map(str::to_owned)
        };
        let combined =
            attribute("r").ok_or_else(|| denied("the SCRAM challenge has no nonce".to_owned()))?;
        if !combined.starts_with(&nonce) || combined.len() <= nonce.len() {
            return Err(denied(
                "the SCRAM challenge does not extend our nonce".to_owned(),
            ));
        }
        let salt = attribute("s")
            .and_then(|salt| base64::engine::general_purpose::STANDARD.decode(salt).ok())
            .ok_or_else(|| denied("the SCRAM challenge has no valid salt".to_owned()))?;
        let iterations: u32 = attribute("i")
            .and_then(|count| count.parse().ok())
            .ok_or_else(|| denied("the SCRAM challenge has no iteration count".to_owned()))?;
        let verifier = spyd_server::ScramVerifier::from_password(password, &salt, iterations)?;
        let client_final = format!("c=biws,r={combined}");
        let proof = verifier.client_proof(password, &client_first, &server_first, &client_final)?;
        let expected = verifier
            .verify(&client_first, &server_first, &client_final, &proof)?
            .ok_or_else(|| denied("the SCRAM proof could not be computed".to_owned()))?;
        self.send(&Request::ScramProof {
            proof,
            client_final,
        })?;
        match self.receive()? {
            Response::ScramAuthenticated { server_final, .. } => {
                if server_final.strip_prefix("v=") == Some(expected.as_str()) {
                    Ok(())
                } else {
                    Err(denied(
                        "the server's SCRAM signature is wrong; it does not hold this user's \
                         verifier"
                            .to_owned(),
                    ))
                }
            }
            Response::Error { message, .. } => Err(denied(message)),
            other => Err(SpydError::Internal(format!(
                "the server answered `{other:?}` to a SCRAM proof"
            ))),
        }
    }

    /// Select the database later statements run against.
    pub fn use_database(&mut self, database: &str) -> SpydResult<String> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        self.send(&Request::UseDatabase {
            id,
            database: database.to_owned(),
        })?;
        match self.receive()? {
            Response::DatabaseSelected { database, .. } => Ok(database),
            Response::Error { message, .. } => Err(SpydError::InvalidArgument(message)),
            other => Err(SpydError::Internal(format!(
                "the server answered `{other:?}` to a database switch"
            ))),
        }
    }

    /// A round trip that needs no statement.
    pub fn ping(&mut self) -> SpydResult<()> {
        self.send(&Request::Ping)?;
        match self.receive()? {
            Response::Pong => Ok(()),
            other => Err(SpydError::Internal(format!(
                "the server answered `{other:?}` to a ping"
            ))),
        }
    }

    /// Begin, commit, or roll back an explicit transaction on this connection.
    pub fn transaction(&mut self, action: TransactionAction) -> SpydResult<()> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        self.send(&match action {
            TransactionAction::Begin => Request::BeginTransaction { id },
            TransactionAction::Commit => Request::CommitTransaction { id },
            TransactionAction::Rollback => Request::RollbackTransaction { id },
        })?;
        match self.receive()? {
            Response::TransactionState { .. } => Ok(()),
            Response::Error { message, .. } => Err(SpydError::Query(
                spyd_core::error::QueryError::Execution(message),
            )),
            other => Err(SpydError::Internal(format!(
                "the server answered `{other:?}` to a transaction request"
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
        self.execute_as(id, sql, parameters)
    }

    /// Run one statement under the request id `id`, which [`Client::cancel`]
    /// on another connection of the same user can name to stop it. Choose a
    /// random id so that it names this statement alone.
    pub fn execute_as(&mut self, id: u64, sql: &str, parameters: &[Value]) -> SpydResult<Outcome> {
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

    /// The catalog this session may see: the document of `GET /v1/catalog`.
    pub fn catalog(&mut self) -> SpydResult<serde_json::Value> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        self.send(&Request::Catalog { id })?;
        match self.receive()? {
            Response::Catalog { document, .. } => {
                serde_json::from_str(&document).map_err(|error| {
                    SpydError::Internal(format!(
                        "the server sent a catalog that is not JSON: {error}"
                    ))
                })
            }
            Response::Error { message, .. } => Err(SpydError::Query(
                spyd_core::error::QueryError::Execution(message),
            )),
            other => Err(SpydError::Internal(format!(
                "the server returned an unexpected catalog response: {other:?}"
            ))),
        }
    }

    /// Ask the server to stop the statement `id`: one of this connection's,
    /// or the one running under that id on another connection of the same
    /// user and tenant. Returns whether a running statement was found.
    pub fn cancel(&mut self, id: u64) -> SpydResult<bool> {
        self.send(&Request::Cancel { id })?;
        match self.receive()? {
            Response::Cancelled { found, .. } => Ok(found),
            Response::Error { message, .. } => Err(SpydError::Query(
                spyd_core::error::QueryError::Execution(message),
            )),
            other => Err(SpydError::Internal(format!(
                "the server returned an unexpected cancel response: {other:?}"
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
