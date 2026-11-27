//! The official Rust driver for SpydDB.
//!
//! It speaks the SpydWire protocol directly, defaulting to the binary `SPD2`
//! fast path with transparent `SPD1` JSON fallback. Every frame begins with a
//! 12-byte header of magic, body length and CRC32C. The frame types come from
//! `spyd-wire`, so the driver and the server cannot disagree about a message's
//! shape.
//!
//! ```no_run
//! # fn main() -> Result<(), spyd_rust_driver::Error> {
//! use spyd_core::types::datum::Value;
//! use spyd_rust_driver::Client;
//!
//! let mut client = Client::connect("spyddb://user:token@127.0.0.1:5433/db")?;
//! let rows = client.query("users | where age > $1", &[Value::I64(30)])?;
//! for row in &rows {
//!     if let Value::Text(name) = &row[1] {
//!         println!("{name}");
//!     }
//! }
//! # Ok(())
//! # }
//! ```
//!
//! By default this crate is synchronous with zero runtime dependencies.
//! Enable the opt-in `async` Cargo feature (`features = ["async"]`) for native
//! Tokio + `tokio-rustls` non-blocking [`AsyncClient`], [`AsyncPool`], and
//! [`orm::AsyncDatabase`].

#[cfg(feature = "async")]
pub mod async_client;
pub mod orm;

#[cfg(feature = "async")]
pub use async_client::{AsyncClient, AsyncPool, PooledAsyncClient};

use std::io::BufReader;
use std::net::{TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName};
use rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned};
use spyd_core::types::datum::Value;
use spyd_wire::{
    Column, DEFAULT_MAX_FRAME_BYTES, DEFAULT_PORT, HEADER_BYTES, Request, Response,
    TransactionStatus, WireFormat, decode_response, decode_response_v2, read_frame_versioned,
    write_frame_in_place,
};

/// What went wrong.
#[derive(Debug)]
pub enum Error {
    /// The connection could not be opened.
    Connect(std::io::Error),
    /// A frame could not be sent or read.
    Io(std::io::Error),
    /// The server refused the credential.
    Authentication(String),
    /// The statement failed. The text is the server's, and it never holds the
    /// caller's credential.
    Query(String),
    /// A message did not mean what this driver expected.
    Protocol(String),
    /// An ORM value could not be validated or converted.
    Value(String),
    /// A model schema definition or migration check failed.
    Schema(String),
    /// A single-row query returned zero rows.
    NoResult,
    /// A single-row query returned more than one row.
    MultipleResults(usize),
}

impl std::fmt::Display for Error {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Connect(error) => write!(formatter, "cannot connect: {error}"),
            Error::Io(error) => write!(formatter, "the connection failed: {error}"),
            Error::Authentication(message) => {
                write!(formatter, "authentication refused: {message}")
            }
            Error::Query(message) => write!(formatter, "{message}"),
            Error::Protocol(message) => {
                write!(formatter, "the server said something unexpected: {message}")
            }
            Error::Value(message) => write!(formatter, "invalid value: {message}"),
            Error::Schema(message) => write!(formatter, "schema error: {message}"),
            Error::NoResult => write!(formatter, "the query returned no rows"),
            Error::MultipleResults(count) => write!(formatter, "expected one row, got {count}"),
        }
    }
}

impl std::error::Error for Error {}

impl From<std::io::Error> for Error {
    fn from(error: std::io::Error) -> Error {
        Error::Io(error)
    }
}

/// A connection string, resolved.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Options {
    /// The host.
    pub host: String,
    /// The port.
    pub port: u16,
    /// The user, when the credential is a password.
    pub user: Option<String>,
    /// The token or password.
    pub password: Option<String>,
    /// The database, when the string names one.
    pub database: Option<String>,
    /// How long connecting and each exchange may take. Zero means no limit.
    pub timeout: Option<Duration>,
    /// The largest frame body the driver accepts.
    pub max_frame_bytes: usize,
    /// Whether to wrap the Wire connection in TLS.
    pub tls: bool,
    /// Optional path to a PEM CA certificate bundle for TLS server verification.
    pub ca_cert: Option<PathBuf>,
    /// Optional TLS server name (SNI) overriding `host` for verification.
    pub server_name: Option<String>,
}

impl Default for Options {
    fn default() -> Options {
        Options {
            host: "127.0.0.1".to_owned(),
            port: DEFAULT_PORT,
            user: None,
            password: None,
            database: None,
            timeout: None,
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            tls: false,
            ca_cert: None,
            server_name: None,
        }
    }
}

impl Options {
    /// Read `spyddb://user:password@host:port/database?tls=true&ca=...&server_name=...`
    /// or `spydwire://...`.
    pub fn parse(text: &str) -> Result<Options, Error> {
        let trimmed = text
            .strip_prefix("spyddb://")
            .or_else(|| text.strip_prefix("spydwire://"))
            .ok_or_else(|| {
                Error::Protocol(format!(
                    "`{text}` is not a spyddb:// or spydwire:// connection string"
                ))
            })?;
        let mut options = Options::default();
        // Split query parameters first so `/` inside `?ca=/path/to/ca.crt`
        // does not split the database name and `@` does not affect credentials.
        let (endpoint, query) = match trimmed.split_once('?') {
            Some((endpoint, query)) => (endpoint, Some(query)),
            None => (trimmed, None),
        };
        // The user information is before the last `@`, so a password holding
        // one still parses.
        let (credentials, rest) = match endpoint.rsplit_once('@') {
            Some((credentials, rest)) => (Some(credentials), rest),
            None => (None, endpoint),
        };
        if let Some(credentials) = credentials {
            let (user, password) = match credentials.split_once(':') {
                Some((user, password)) => (Some(user), Some(password)),
                None => (None, Some(credentials)),
            };
            options.user = user.map(|user| user.to_owned());
            options.password = password.map(|password| password.to_owned());
        }
        let (authority, database) = match rest.split_once('/') {
            Some((authority, database)) if !database.is_empty() => (authority, Some(database)),
            Some((authority, _)) => (authority, None),
            None => (rest, None),
        };
        options.database = database.map(|database| database.to_owned());
        match authority.rsplit_once(':') {
            Some((host, port)) if port.chars().all(|c| c.is_ascii_digit()) => {
                options.host = host.to_owned();
                options.port = port
                    .parse()
                    .map_err(|_| Error::Protocol(format!("`{port}` is not a port")))?;
            }
            _ if !authority.is_empty() => options.host = authority.to_owned(),
            _ => {}
        }
        if options.host.is_empty() {
            options.host = "127.0.0.1".to_owned();
        }
        if let Some(query) = query {
            parse_query(query, &mut options)?;
        }
        Ok(options)
    }

    /// The address to dial.
    pub fn address(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }
}

fn parse_query(query: &str, options: &mut Options) -> Result<(), Error> {
    let mut tls_flag: Option<bool> = None;
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (raw_key, raw_value) = pair.split_once('=').ok_or_else(|| {
            Error::Protocol(format!("malformed connection query parameter `{pair}`"))
        })?;
        let key = percent_decode(raw_key)?;
        let value = percent_decode(raw_value)?;
        match key.as_str() {
            "tls" => {
                let parsed = match value.to_ascii_lowercase().as_str() {
                    "true" | "1" | "yes" => true,
                    "false" | "0" | "no" => false,
                    _ => return Err(Error::Protocol(format!("invalid `tls` option `{value}`"))),
                };
                tls_flag = Some(parsed);
            }
            "ca" | "ca_cert" => {
                if value.is_empty() {
                    return Err(Error::Protocol(
                        "`ca` query option cannot be empty".to_owned(),
                    ));
                }
                options.ca_cert = Some(PathBuf::from(value));
            }
            "server_name" => {
                if value.is_empty() {
                    return Err(Error::Protocol(
                        "`server_name` query option cannot be empty".to_owned(),
                    ));
                }
                options.server_name = Some(value);
            }
            other => {
                return Err(Error::Protocol(format!(
                    "unknown connection query option `{other}`"
                )));
            }
        }
    }
    if tls_flag == Some(false) && (options.ca_cert.is_some() || options.server_name.is_some()) {
        return Err(Error::Protocol(
            "cannot set `ca` or `server_name` when `tls=false`".to_owned(),
        ));
    }
    options.tls = tls_flag.unwrap_or(options.ca_cert.is_some());
    Ok(())
}

fn percent_decode(input: &str) -> Result<String, Error> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            if index + 2 >= bytes.len() {
                return Err(Error::Protocol(format!(
                    "truncated percent escape in connection string `{input}`"
                )));
            }
            let high = hex_nibble(bytes[index + 1]).ok_or_else(|| {
                Error::Protocol(format!(
                    "invalid percent escape in connection string `{input}`"
                ))
            })?;
            let low = hex_nibble(bytes[index + 2]).ok_or_else(|| {
                Error::Protocol(format!(
                    "invalid percent escape in connection string `{input}`"
                ))
            })?;
            out.push((high << 4) | low);
            index += 3;
        } else {
            out.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(out).map_err(|_| {
        Error::Protocol(format!(
            "connection string parameter `{input}` is not valid UTF-8"
        ))
    })
}

fn hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

enum Transport {
    Plain(BufReader<TcpStream>),
    Tls(Box<BufReader<StreamOwned<ClientConnection, TcpStream>>>),
}

impl Transport {
    fn write_frame_in_place(
        &mut self,
        format: WireFormat,
        frame_buf: &mut [u8],
    ) -> Result<(), Error> {
        match self {
            Transport::Plain(reader) => {
                let stream = reader.get_mut();
                write_frame_in_place(stream, format, frame_buf)?;
            }
            Transport::Tls(reader) => {
                let stream = reader.get_mut();
                write_frame_in_place(stream, format, frame_buf)?;
            }
        }
        Ok(())
    }

    fn read_frame_versioned(
        &mut self,
        max_frame_bytes: usize,
    ) -> Result<(WireFormat, Vec<u8>), Error> {
        let frame = match self {
            Transport::Plain(reader) => read_frame_versioned(reader, max_frame_bytes),
            Transport::Tls(reader) => read_frame_versioned(&mut **reader, max_frame_bytes),
        };
        frame.map_err(Error::Io)
    }
}

fn build_tls_config(ca_cert: Option<&Path>) -> Result<ClientConfig, Error> {
    let mut roots = RootCertStore::empty();
    if let Some(ca_path) = ca_cert {
        let certs = CertificateDer::pem_file_iter(ca_path).map_err(|error| {
            Error::Protocol(format!(
                "cannot read CA certificate `{}`: {error}",
                ca_path.display()
            ))
        })?;
        let mut loaded = 0usize;
        for cert in certs {
            let cert = cert.map_err(|error| {
                Error::Protocol(format!(
                    "invalid CA certificate in `{}`: {error}",
                    ca_path.display()
                ))
            })?;
            roots.add(cert).map_err(|error| {
                Error::Protocol(format!(
                    "untrusted CA certificate in `{}`: {error}",
                    ca_path.display()
                ))
            })?;
            loaded += 1;
        }
        if loaded == 0 {
            return Err(Error::Protocol(format!(
                "no PEM certificates found in `{}`",
                ca_path.display()
            )));
        }
    } else {
        let result = rustls_native_certs::load_native_certs();
        for cert in result.certs {
            let _ = roots.add(cert);
        }
        if roots.is_empty() {
            let detail = result
                .errors
                .into_iter()
                .next()
                .map(|error| error.to_string())
                .unwrap_or_else(|| "no trusted root certificates found".to_owned());
            return Err(Error::Protocol(format!(
                "cannot load system CA certificates: {detail}"
            )));
        }
    }
    Ok(
        ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .map_err(|error| Error::Protocol(format!("cannot configure TLS protocols: {error}")))?
            .with_root_certificates(roots)
            .with_no_client_auth(),
    )
}

pub(crate) fn build_tls_client_config(
    options: &Options,
) -> Result<(Arc<ClientConfig>, ServerName<'static>), Error> {
    let config = build_tls_config(options.ca_cert.as_deref())?;
    let name = options
        .server_name
        .as_deref()
        .unwrap_or(&options.host)
        .to_owned();
    let server_name = ServerName::try_from(name.clone())
        .map_err(|error| Error::Protocol(format!("invalid TLS server name `{name}`: {error}")))?;
    Ok((Arc::new(config), server_name))
}

pub(crate) fn auth_request(options: &Options) -> Result<Request, Error> {
    match (&options.user, &options.password) {
        (Some(user), Some(password)) => Ok(Request::AuthenticatePassword {
            user: user.clone(),
            password: password.clone(),
        }),
        (None, Some(token)) => Ok(Request::Authenticate {
            token: token.clone(),
        }),
        _ => Err(Error::Protocol(
            "a connection needs a token, or a user and password".to_owned(),
        )),
    }
}

pub(crate) fn is_transport_error(error: &Error) -> bool {
    matches!(error, Error::Io(_) | Error::Protocol(_) | Error::Connect(_))
}

/// Metadata for a prepared statement held in the server's cache.
#[derive(Debug, Clone)]
pub struct PreparedStatement {
    /// Server-assigned prepared statement identifier.
    pub id: u64,
    /// Whether the prepared statement is read-only.
    pub read_only: bool,
    /// Output columns resolved at prepare time.
    pub columns: Vec<Column>,
}

/// One authenticated connection.
pub struct Client {
    transport: Transport,
    options: Options,
    next_id: u64,
    out_buf: Vec<u8>,
}

impl Client {
    /// Connect with a connection string.
    pub fn connect(dsn: &str) -> Result<Client, Error> {
        Client::open(Options::parse(dsn)?)
    }

    /// Connect with explicit options.
    pub fn open(options: Options) -> Result<Client, Error> {
        let address = options.address();
        let stream = match address.to_socket_addrs()?.next() {
            Some(address) => TcpStream::connect(address).map_err(Error::Connect)?,
            None => {
                return Err(Error::Connect(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    format!("`{address}` names no address"),
                )));
            }
        };
        stream.set_nodelay(true).ok();
        if let Some(timeout) = options.timeout {
            stream.set_read_timeout(Some(timeout))?;
            stream.set_write_timeout(Some(timeout))?;
        }
        let transport = if options.tls || options.ca_cert.is_some() {
            let (config, server_name) = build_tls_client_config(&options)?;
            let connection = ClientConnection::new(config, server_name).map_err(|error| {
                Error::Protocol(format!("cannot build TLS connection: {error}"))
            })?;
            let mut tls = StreamOwned::new(connection, stream);
            while tls.conn.is_handshaking() {
                tls.conn
                    .complete_io(&mut tls.sock)
                    .map_err(Error::Connect)?;
            }
            Transport::Tls(Box::new(BufReader::with_capacity(64 * 1024, tls)))
        } else {
            Transport::Plain(BufReader::with_capacity(64 * 1024, stream))
        };
        let mut client = Client {
            transport,
            options,
            next_id: 1,
            out_buf: Vec::with_capacity(512),
        };
        client.authenticate()?;
        Ok(client)
    }

    /// Prove the configured credential.
    fn authenticate(&mut self) -> Result<(), Error> {
        let request = auth_request(&self.options)?;
        match self.exchange(&request)? {
            Response::Authenticated { .. } | Response::ScramAuthenticated { .. } => Ok(()),
            Response::Error { message, .. } => Err(Error::Authentication(message)),
            other => Err(Error::Protocol(format!("{other:?}"))),
        }
    }

    /// Send one request over `SPD2` binary framing and decode either `SPD2` or `SPD1` answer.
    fn exchange(&mut self, request: &Request) -> Result<Response, Error> {
        self.out_buf.clear();
        self.out_buf.resize(HEADER_BYTES, 0);
        spyd_wire::binary::encode_request_into(&mut self.out_buf, request)
            .map_err(|error| Error::Protocol(format!("a request cannot be encoded: {error}")))?;
        self.transport
            .write_frame_in_place(WireFormat::Binary, &mut self.out_buf)?;
        let (format, frame) = self
            .transport
            .read_frame_versioned(self.options.max_frame_bytes)?;
        match format {
            WireFormat::Binary => decode_response_v2(&frame)
                .map_err(|error| Error::Protocol(format!("a response is not valid SPD2: {error}"))),
            WireFormat::Json => decode_response(&frame)
                .map_err(|error| Error::Protocol(format!("a response is not JSON: {error}"))),
        }
    }

    /// Run a statement and answer its rows.
    pub fn query(&mut self, sql: &str, parameters: &[Value]) -> Result<Vec<Vec<Value>>, Error> {
        let response = self.run(sql, parameters)?;
        match response {
            Response::Result { rows, .. } => Ok(rows),
            other => Err(unexpected(&other)),
        }
    }

    /// Run a statement and answer its rows with the columns they were read with.
    pub fn query_with_columns(
        &mut self,
        sql: &str,
        parameters: &[Value],
    ) -> Result<(Vec<Column>, Vec<Vec<Value>>), Error> {
        match self.run(sql, parameters)? {
            Response::Result { columns, rows, .. } => Ok((columns, rows)),
            other => Err(unexpected(&other)),
        }
    }

    /// Run a statement and answer how many rows it changed.
    pub fn execute(&mut self, sql: &str, parameters: &[Value]) -> Result<u64, Error> {
        match self.run(sql, parameters)? {
            Response::Result { affected, .. } => Ok(affected),
            other => Err(unexpected(&other)),
        }
    }

    /// Run a statement and answer the whole result: the columns, the rows, the
    /// affected count and the message a statement that wrote rows reports.
    pub fn run(&mut self, sql: &str, parameters: &[Value]) -> Result<Response, Error> {
        let id = self.next_id;
        self.next_id += 1;
        let request = Request::Query {
            id,
            sql: sql.to_owned(),
            parameters: parameters.to_vec(),
        };
        match self.exchange(&request)? {
            Response::Error { message, .. } => Err(Error::Query(message)),
            other => Ok(other),
        }
    }

    /// Analyze and cache a statement on the server for repeated execution.
    pub fn prepare(&mut self, sql: &str) -> Result<PreparedStatement, Error> {
        let id = self.next_id;
        self.next_id += 1;
        let request = Request::PrepareStatement {
            id,
            sql: sql.to_owned(),
        };
        match self.exchange(&request)? {
            Response::StatementPrepared {
                statement_id,
                read_only,
                columns,
                ..
            } => Ok(PreparedStatement {
                id: statement_id,
                read_only,
                columns,
            }),
            Response::Error { message, .. } => Err(Error::Query(message)),
            other => Err(unexpected(&other)),
        }
    }

    /// Execute a prepared statement and return the full wire response.
    pub fn execute_prepared(
        &mut self,
        statement_id: u64,
        parameters: &[Value],
    ) -> Result<Response, Error> {
        let id = self.next_id;
        self.next_id += 1;
        let request = Request::ExecutePrepared {
            id,
            statement_id,
            parameters: parameters.to_vec(),
        };
        match self.exchange(&request)? {
            Response::Error { message, .. } => Err(Error::Query(message)),
            other => Ok(other),
        }
    }

    /// Execute a prepared statement and return its rows.
    pub fn query_prepared(
        &mut self,
        statement_id: u64,
        parameters: &[Value],
    ) -> Result<Vec<Vec<Value>>, Error> {
        match self.execute_prepared(statement_id, parameters)? {
            Response::Result { rows, .. } => Ok(rows),
            other => Err(unexpected(&other)),
        }
    }

    /// Execute a prepared statement and return its column descriptors and rows.
    pub fn query_prepared_with_columns(
        &mut self,
        statement_id: u64,
        parameters: &[Value],
    ) -> Result<(Vec<Column>, Vec<Vec<Value>>), Error> {
        match self.execute_prepared(statement_id, parameters)? {
            Response::Result { columns, rows, .. } => Ok((columns, rows)),
            other => Err(unexpected(&other)),
        }
    }

    /// Close a previously prepared statement on the server.
    pub fn close_prepared(&mut self, statement_id: u64) -> Result<bool, Error> {
        let id = self.next_id;
        self.next_id += 1;
        let request = Request::ClosePrepared { id, statement_id };
        match self.exchange(&request)? {
            Response::StatementClosed { closed, .. } => Ok(closed),
            Response::Error { message, .. } => Err(Error::Query(message)),
            other => Err(unexpected(&other)),
        }
    }

    /// Select the active database for this connection.
    pub fn use_database(&mut self, database: &str) -> Result<String, Error> {
        let id = self.next_id;
        self.next_id += 1;
        let request = Request::UseDatabase {
            id,
            database: database.to_owned(),
        };
        match self.exchange(&request)? {
            Response::DatabaseSelected { database, .. } => Ok(database),
            Response::Error { message, .. } => Err(Error::Query(message)),
            other => Err(unexpected(&other)),
        }
    }

    /// Start an interactive transaction on this connection.
    pub fn begin(&mut self) -> Result<(), Error> {
        let id = self.next_id;
        self.next_id += 1;
        match self.exchange(&Request::BeginTransaction { id })? {
            Response::TransactionState {
                state: TransactionStatus::Begun,
                ..
            } => Ok(()),
            Response::Error { message, .. } => Err(Error::Query(message)),
            other => Err(unexpected(&other)),
        }
    }

    /// Commit the active transaction on this connection.
    pub fn commit(&mut self) -> Result<(), Error> {
        let id = self.next_id;
        self.next_id += 1;
        match self.exchange(&Request::CommitTransaction { id })? {
            Response::TransactionState {
                state: TransactionStatus::Committed,
                ..
            } => Ok(()),
            Response::Error { message, .. } => Err(Error::Query(message)),
            other => Err(unexpected(&other)),
        }
    }

    /// Roll back the active transaction on this connection.
    pub fn rollback(&mut self) -> Result<(), Error> {
        let id = self.next_id;
        self.next_id += 1;
        match self.exchange(&Request::RollbackTransaction { id })? {
            Response::TransactionState {
                state: TransactionStatus::RolledBack,
                ..
            } => Ok(()),
            Response::Error { message, .. } => Err(Error::Query(message)),
            other => Err(unexpected(&other)),
        }
    }

    /// Check that the server is alive without running SQL.
    pub fn ping(&mut self) -> Result<(), Error> {
        match self.exchange(&Request::Ping)? {
            Response::Pong => Ok(()),
            other => Err(unexpected(&other)),
        }
    }

    /// Ask the server to stop the statement with this identifier.
    pub fn cancel(&mut self, id: u64) -> Result<bool, Error> {
        match self.exchange(&Request::Cancel { id })? {
            Response::Cancelled { found, .. } => Ok(found),
            other => Err(unexpected(&other)),
        }
    }

    /// The identifier the next statement will use.
    pub fn next_id(&self) -> u64 {
        self.next_id
    }
}

pub(crate) fn unexpected(response: &Response) -> Error {
    Error::Protocol(format!("{response:?}"))
}

/// A pool of connections, for a caller that runs statements concurrently.
///
/// A pool is what a service wants: opening a connection costs a handshake and
/// an authentication, and a request-per-connection client pays both every time.
pub struct Pool {
    options: Options,
    idle: std::sync::Mutex<Vec<Client>>,
    open: std::sync::atomic::AtomicUsize,
    max_open: usize,
    max_idle: usize,
}

impl Pool {
    /// A pool over a connection string.
    pub fn new(dsn: &str, max_open: usize, max_idle: usize) -> Result<Pool, Error> {
        Ok(Pool {
            options: Options::parse(dsn)?,
            idle: std::sync::Mutex::new(Vec::new()),
            open: std::sync::atomic::AtomicUsize::new(0),
            max_open,
            max_idle,
        })
    }

    /// A pool over explicit options.
    pub fn with_options(options: Options, max_open: usize, max_idle: usize) -> Pool {
        Pool {
            options,
            idle: std::sync::Mutex::new(Vec::new()),
            open: std::sync::atomic::AtomicUsize::new(0),
            max_open,
            max_idle,
        }
    }

    /// Take a connection, opening one when none is idle.
    pub fn acquire(&self) -> Result<Client, Error> {
        if let Some(client) = self.idle.lock().expect("the pool lock").pop() {
            return Ok(client);
        }
        if self.max_open > 0
            && self.open.load(std::sync::atomic::Ordering::Acquire) >= self.max_open
        {
            return Err(Error::Protocol(format!(
                "the pool is full at {} connections",
                self.max_open
            )));
        }
        self.open.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        match Client::open(self.options.clone()) {
            Ok(client) => Ok(client),
            Err(error) => {
                self.open.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
                Err(error)
            }
        }
    }

    /// Return a healthy connection to the pool.
    pub fn release(&self, client: Client) {
        let mut idle = self.idle.lock().expect("the pool lock");
        if self.max_idle > 0 && idle.len() >= self.max_idle {
            drop(idle);
            self.open.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
            return;
        }
        idle.push(client);
    }

    /// Discard a broken or dirty connection without returning it to the pool.
    pub fn discard(&self, client: Client) {
        drop(client);
        self.open.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }

    /// Check out a pooled connection for one operation, discarding it on transport errors.
    pub fn with_client<T>(
        &self,
        f: impl FnOnce(&mut Client) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let mut client = self.acquire()?;
        let outcome = f(&mut client);
        if outcome.as_ref().is_err_and(is_transport_error) {
            self.discard(client);
        } else {
            self.release(client);
        }
        outcome
    }

    /// Run a read on a pooled connection.
    pub fn query(&self, sql: &str, parameters: &[Value]) -> Result<Vec<Vec<Value>>, Error> {
        self.with_client(|client| client.query(sql, parameters))
    }

    /// Run a write on a pooled connection.
    pub fn execute(&self, sql: &str, parameters: &[Value]) -> Result<u64, Error> {
        self.with_client(|client| client.execute(sql, parameters))
    }

    /// How many connections the pool holds, idle or checked out.
    pub fn open(&self) -> usize {
        self.open.load(std::sync::atomic::Ordering::Acquire)
    }

    /// The idle connections, for a caller that wants to see reuse.
    pub fn idle(&self) -> usize {
        self.idle.lock().expect("the pool lock").len()
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        let mut idle = self.idle.lock().expect("the pool lock");
        idle.clear();
        self.open.store(0, std::sync::atomic::Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn options_parse_accepts_spydwire_and_spyddb_schemes() {
        let opts = Options::parse("spydwire://tok@localhost:5433?tls=true&server_name=db").unwrap();
        assert!(opts.tls);
        assert_eq!(opts.host, "localhost");
        assert_eq!(opts.port, 5433);
        assert_eq!(opts.password.as_deref(), Some("tok"));
        assert_eq!(opts.server_name.as_deref(), Some("db"));
    }

    #[test]
    fn spd2_frame_roundtrips_locally_through_transport_methods() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream);
            let (fmt, body) = spyd_wire::read_frame_versioned(&mut reader, 1024 * 1024).unwrap();
            assert_eq!(fmt, WireFormat::Binary);
            let req = spyd_wire::decode_request_v2(&body).unwrap();
            assert!(matches!(req, Request::Ping));
            let resp_body = spyd_wire::encode_response_v2(&Response::Pong).unwrap();
            spyd_wire::write_frame_v2(reader.get_mut(), &resp_body).unwrap();
        });
        let stream = TcpStream::connect(addr).unwrap();
        let mut client = Client {
            transport: Transport::Plain(BufReader::with_capacity(64 * 1024, stream)),
            options: Options::default(),
            next_id: 1,
            out_buf: Vec::with_capacity(128),
        };
        client.ping().unwrap();
        server.join().unwrap();
    }
}
