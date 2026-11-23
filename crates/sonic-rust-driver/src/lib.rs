//! The official Rust driver for SonicDB.
//!
//! It speaks the SonicWire frame protocol directly, which is the same format
//! the server's own listener reads: a 12-byte header of magic, body length and
//! CRC32C, then a JSON body. The frame types come from `sonic-wire`, so the
//! driver and the server cannot disagree about a message's shape.
//!
//! ```no_run
//! # fn main() -> Result<(), sonic_rust_driver::Error> {
//! use sonic_core::types::datum::Value;
//! use sonic_rust_driver::Client;
//!
//! let mut client = Client::connect("sonicdb://user:token@127.0.0.1:5433/db")?;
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
//! Everything is synchronous: a driver that opened a runtime of its own would
//! force one on a caller who already has one, and a caller that wants async can
//! put these calls on a thread of its own.

use std::io::{BufReader, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

use sonic_core::types::datum::Value;
use sonic_wire::{Column, Request, Response, DEFAULT_MAX_FRAME_BYTES, DEFAULT_PORT};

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
}

impl std::fmt::Display for Error {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Connect(error) => write!(formatter, "cannot connect: {error}"),
            Error::Io(error) => write!(formatter, "the connection failed: {error}"),
            Error::Authentication(message) => write!(formatter, "authentication refused: {message}"),
            Error::Query(message) => write!(formatter, "{message}"),
            Error::Protocol(message) => write!(formatter, "the server said something unexpected: {message}"),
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
        }
    }
}

impl Options {
    /// Read `sonicdb://user:password@host:port/database`.
    pub fn parse(text: &str) -> Result<Options, Error> {
        let trimmed = text.strip_prefix("sonicdb://").ok_or_else(|| {
            Error::Protocol(format!("`{text}` is not a sonicdb:// connection string"))
        })?;
        let mut options = Options::default();
        // The user information is before the last `@`, so a password holding
        // one still parses.
        let (credentials, rest) = match trimmed.rsplit_once('@') {
            Some((credentials, rest)) => (Some(credentials), rest),
            None => (None, trimmed),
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
                options.port = port.parse().map_err(|_| {
                    Error::Protocol(format!("`{port}` is not a port"))
                })?;
            }
            _ if !authority.is_empty() => options.host = authority.to_owned(),
            _ => {}
        }
        if options.host.is_empty() {
            options.host = "127.0.0.1".to_owned();
        }
        Ok(options)
    }

    /// The address to dial.
    pub fn address(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }
}

/// One authenticated connection.
pub struct Client {
    stream: TcpStream,
    reader: BufReader<TcpStream>,
    options: Options,
    next_id: u64,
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
        let reader = BufReader::new(stream.try_clone()?);
        let mut client = Client {
            stream,
            reader,
            options,
            next_id: 1,
        };
        client.authenticate()?;
        Ok(client)
    }

    /// Prove the configured credential.
    fn authenticate(&mut self) -> Result<(), Error> {
        let request = match (&self.options.user, &self.options.password) {
            (Some(user), Some(password)) => Request::AuthenticatePassword {
                user: user.clone(),
                password: password.clone(),
            },
            (None, Some(token)) => Request::Authenticate {
                token: token.clone(),
            },
            _ => {
                return Err(Error::Protocol(
                    "a connection needs a token, or a user and password".to_owned(),
                ));
            }
        };
        match self.exchange(&request)? {
            Response::Authenticated { .. } | Response::ScramAuthenticated { .. } => Ok(()),
            Response::Error { message, .. } => Err(Error::Authentication(message)),
            other => Err(Error::Protocol(format!("{other:?}"))),
        }
    }

    /// Send one request and read its answer.
    fn exchange(&mut self, request: &Request) -> Result<Response, Error> {
        let body = serde_json::to_vec(request)
            .map_err(|error| Error::Protocol(format!("a request cannot be encoded: {error}")))?;
        sonic_wire::write_frame(&mut self.stream, &body)?;
        self.stream.flush()?;
        let frame = sonic_wire::read_frame(&mut self.reader, self.options.max_frame_bytes)
            .map_err(Error::Io)?;
        sonic_wire::decode_response(&frame)
            .map_err(|error| Error::Protocol(format!("a response is not JSON: {error}")))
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

fn unexpected(response: &Response) -> Error {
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

    /// Return a connection.
    pub fn release(&self, client: Client) {
        let mut idle = self.idle.lock().expect("the pool lock");
        if self.max_idle > 0 && idle.len() >= self.max_idle {
            drop(idle);
            self.open.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
            return;
        }
        idle.push(client);
    }

    /// Run a read on a pooled connection.
    pub fn query(&self, sql: &str, parameters: &[Value]) -> Result<Vec<Vec<Value>>, Error> {
        let mut client = self.acquire()?;
        let rows = client.query(sql, parameters);
        self.release(client);
        rows
    }

    /// Run a write on a pooled connection.
    pub fn execute(&self, sql: &str, parameters: &[Value]) -> Result<u64, Error> {
        let mut client = self.acquire()?;
        let affected = client.execute(sql, parameters);
        self.release(client);
        affected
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
