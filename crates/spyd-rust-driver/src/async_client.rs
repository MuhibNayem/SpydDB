//! Native non-blocking Tokio + `tokio-rustls` SpydDB client and bounded async pool.
//!
//! Speaks SpydWire v2 (`SPD2`) binary framing with transparent `SPD1` JSON
//! fallback over `tokio::net::TcpStream` and `tokio_rustls::TlsConnector`.

use std::future::Future;
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use spyd_core::types::datum::Value;
use spyd_wire::{
    Column, HEADER_BYTES, Request, Response, TransactionStatus, WireFormat, decode_response,
    decode_response_v2, finalize_frame_in_place, parse_frame_header, verify_frame_checksum,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;

use crate::{
    Error, Options, PreparedStatement, auth_request, build_tls_client_config, is_transport_error,
    unexpected,
};

const BUFFER_CAPACITY: usize = 64 * 1024;
const SHRINK_THRESHOLD_CAP: usize = 256 * 1024;

enum AsyncTransport {
    Plain(BufReader<TcpStream>),
    Tls(Box<BufReader<TlsStream<TcpStream>>>),
}

async fn write_frame<S: AsyncWrite + Unpin>(
    stream: &mut S,
    format: WireFormat,
    frame_buf: &mut [u8],
) -> Result<(), Error> {
    finalize_frame_in_place(format, frame_buf).map_err(Error::Io)?;
    stream.write_all(frame_buf).await.map_err(Error::Io)?;
    stream.flush().await.map_err(Error::Io)?;
    Ok(())
}

async fn read_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
    max_frame_bytes: usize,
    in_buf: &mut Vec<u8>,
) -> Result<WireFormat, Error> {
    let mut header = [0u8; HEADER_BYTES];
    reader.read_exact(&mut header).await.map_err(Error::Io)?;
    let (format, length, expected_crc) =
        parse_frame_header(&header, max_frame_bytes).map_err(Error::Io)?;
    in_buf.resize(length, 0);
    reader.read_exact(in_buf).await.map_err(Error::Io)?;
    verify_frame_checksum(in_buf, expected_crc).map_err(Error::Io)?;
    Ok(format)
}

impl AsyncTransport {
    async fn write_frame_in_place(
        &mut self,
        format: WireFormat,
        frame_buf: &mut [u8],
    ) -> Result<(), Error> {
        match self {
            AsyncTransport::Plain(reader) => {
                write_frame(reader.get_mut(), format, frame_buf).await
            }
            AsyncTransport::Tls(reader) => {
                write_frame(reader.get_mut(), format, frame_buf).await
            }
        }
    }

    async fn read_frame_versioned(
        &mut self,
        max_frame_bytes: usize,
        in_buf: &mut Vec<u8>,
    ) -> Result<WireFormat, Error> {
        match self {
            AsyncTransport::Plain(reader) => {
                read_frame(reader, max_frame_bytes, in_buf).await
            }
            AsyncTransport::Tls(reader) => {
                read_frame(&mut **reader, max_frame_bytes, in_buf).await
            }
        }
    }
}

async fn apply_timeout<T, Fut>(
    timeout: Option<Duration>,
    fut: Fut,
    connect: bool,
) -> Result<T, Error>
where
    Fut: Future<Output = Result<T, Error>>,
{
    match timeout {
        Some(limit) if !limit.is_zero() => match tokio::time::timeout(limit, fut).await {
            Ok(res) => res,
            Err(_) => {
                let err = std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "SpydWire async operation timed out",
                );
                Err(if connect {
                    Error::Connect(err)
                } else {
                    Error::Io(err)
                })
            }
        },
        _ => fut.await,
    }
}

/// One asynchronous, authenticated SpydWire `SPD2` connection driven by Tokio.
pub struct AsyncClient {
    transport: AsyncTransport,
    options: Options,
    next_id: u64,
    out_buf: Vec<u8>,
    in_buf: Vec<u8>,
}

impl AsyncClient {
    /// Connect asynchronously with a `spyddb://` or `spydwire://` connection string.
    pub async fn connect(dsn: &str) -> Result<AsyncClient, Error> {
        AsyncClient::open(Options::parse(dsn)?).await
    }

    /// Connect asynchronously with explicit [`Options`].
    pub async fn open(options: Options) -> Result<AsyncClient, Error> {
        let address = options.address();
        let stream = apply_timeout(
            options.timeout,
            async { TcpStream::connect(&address).await.map_err(Error::Connect) },
            true,
        )
        .await?;
        stream.set_nodelay(true).ok();

        let transport = if options.tls || options.ca_cert.is_some() {
            let (config, server_name) = build_tls_client_config(&options)?;
            let connector = TlsConnector::from(config);
            let tls = apply_timeout(
                options.timeout,
                async {
                    connector
                        .connect(server_name, stream)
                        .await
                        .map_err(Error::Connect)
                },
                true,
            )
            .await?;
            AsyncTransport::Tls(Box::new(BufReader::with_capacity(BUFFER_CAPACITY, tls)))
        } else {
            AsyncTransport::Plain(BufReader::with_capacity(BUFFER_CAPACITY, stream))
        };

        let mut client = AsyncClient {
            transport,
            options,
            next_id: 1,
            out_buf: Vec::with_capacity(512),
            in_buf: Vec::with_capacity(4096),
        };
        client.authenticate().await?;
        Ok(client)
    }

    async fn authenticate(&mut self) -> Result<(), Error> {
        let request = auth_request(&self.options)?;
        match self.exchange(&request).await? {
            Response::Authenticated { .. } | Response::ScramAuthenticated { .. } => Ok(()),
            Response::Error { message, .. } => Err(Error::Authentication(message)),
            other => Err(Error::Protocol(format!("{other:?}"))),
        }
    }

    async fn exchange(&mut self, request: &Request) -> Result<Response, Error> {
        self.out_buf.clear();
        self.out_buf.resize(HEADER_BYTES, 0);
        spyd_wire::binary::encode_request_into(&mut self.out_buf, request)
            .map_err(|error| Error::Protocol(format!("a request cannot be encoded: {error}")))?;

        let timeout = self.options.timeout;
        let max_frame_bytes = self.options.max_frame_bytes;
        let transport = &mut self.transport;
        let out_buf = &mut self.out_buf;
        let in_buf = &mut self.in_buf;

        let format = apply_timeout(
            timeout,
            async {
                transport
                    .write_frame_in_place(WireFormat::Binary, out_buf)
                    .await?;
                transport
                    .read_frame_versioned(max_frame_bytes, in_buf)
                    .await
            },
            false,
        )
        .await?;

        let response = match format {
            WireFormat::Binary => decode_response_v2(&self.in_buf)
                .map_err(|error| Error::Protocol(format!("a response is not valid SPD2: {error}")))?,
            WireFormat::Json => decode_response(&self.in_buf)
                .map_err(|error| Error::Protocol(format!("a response is not JSON: {error}")))?,
        };
        if self.in_buf.capacity() > SHRINK_THRESHOLD_CAP && self.in_buf.len() < BUFFER_CAPACITY {
            self.in_buf = Vec::with_capacity(BUFFER_CAPACITY);
        }
        Ok(response)
    }

    /// Run a statement and return its rows.
    pub async fn query(&mut self, sql: &str, parameters: &[Value]) -> Result<Vec<Vec<Value>>, Error> {
        match self.run(sql, parameters).await? {
            Response::Result { rows, .. } => Ok(rows),
            other => Err(unexpected(&other)),
        }
    }

    /// Run a statement and return its column descriptors and rows.
    pub async fn query_with_columns(
        &mut self,
        sql: &str,
        parameters: &[Value],
    ) -> Result<(Vec<Column>, Vec<Vec<Value>>), Error> {
        match self.run(sql, parameters).await? {
            Response::Result { columns, rows, .. } => Ok((columns, rows)),
            other => Err(unexpected(&other)),
        }
    }

    /// Run a statement and return the affected row count.
    pub async fn execute(&mut self, sql: &str, parameters: &[Value]) -> Result<u64, Error> {
        match self.run(sql, parameters).await? {
            Response::Result { affected, .. } => Ok(affected),
            other => Err(unexpected(&other)),
        }
    }

    /// Run a statement and return the full wire response.
    pub async fn run(&mut self, sql: &str, parameters: &[Value]) -> Result<Response, Error> {
        let id = self.next_id;
        self.next_id += 1;
        let request = Request::Query {
            id,
            sql: sql.to_owned(),
            parameters: parameters.to_vec(),
        };
        match self.exchange(&request).await? {
            Response::Error { message, .. } => Err(Error::Query(message)),
            other => Ok(other),
        }
    }

    /// Compile and cache a statement on the server for repeated execution.
    pub async fn prepare(&mut self, sql: &str) -> Result<PreparedStatement, Error> {
        let id = self.next_id;
        self.next_id += 1;
        let request = Request::PrepareStatement {
            id,
            sql: sql.to_owned(),
        };
        match self.exchange(&request).await? {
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
    pub async fn execute_prepared(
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
        match self.exchange(&request).await? {
            Response::Error { message, .. } => Err(Error::Query(message)),
            other => Ok(other),
        }
    }

    /// Execute a prepared statement and return its rows.
    pub async fn query_prepared(
        &mut self,
        statement_id: u64,
        parameters: &[Value],
    ) -> Result<Vec<Vec<Value>>, Error> {
        match self.execute_prepared(statement_id, parameters).await? {
            Response::Result { rows, .. } => Ok(rows),
            other => Err(unexpected(&other)),
        }
    }

    /// Execute a prepared statement and return its column descriptors and rows.
    pub async fn query_prepared_with_columns(
        &mut self,
        statement_id: u64,
        parameters: &[Value],
    ) -> Result<(Vec<Column>, Vec<Vec<Value>>), Error> {
        match self.execute_prepared(statement_id, parameters).await? {
            Response::Result { columns, rows, .. } => Ok((columns, rows)),
            other => Err(unexpected(&other)),
        }
    }

    /// Release a server-side prepared statement handle.
    pub async fn close_prepared(&mut self, statement_id: u64) -> Result<bool, Error> {
        let id = self.next_id;
        self.next_id += 1;
        let request = Request::ClosePrepared { id, statement_id };
        match self.exchange(&request).await? {
            Response::StatementClosed { closed, .. } => Ok(closed),
            Response::Error { message, .. } => Err(Error::Query(message)),
            other => Err(unexpected(&other)),
        }
    }

    /// Select the active database for this connection.
    pub async fn use_database(&mut self, database: &str) -> Result<String, Error> {
        let id = self.next_id;
        self.next_id += 1;
        let request = Request::UseDatabase {
            id,
            database: database.to_owned(),
        };
        match self.exchange(&request).await? {
            Response::DatabaseSelected { database, .. } => Ok(database),
            Response::Error { message, .. } => Err(Error::Query(message)),
            other => Err(unexpected(&other)),
        }
    }

    /// Start an interactive transaction on this connection.
    pub async fn begin(&mut self) -> Result<(), Error> {
        let id = self.next_id;
        self.next_id += 1;
        match self.exchange(&Request::BeginTransaction { id }).await? {
            Response::TransactionState {
                state: TransactionStatus::Begun,
                ..
            } => Ok(()),
            Response::Error { message, .. } => Err(Error::Query(message)),
            other => Err(unexpected(&other)),
        }
    }

    /// Commit the active transaction on this connection.
    pub async fn commit(&mut self) -> Result<(), Error> {
        let id = self.next_id;
        self.next_id += 1;
        match self.exchange(&Request::CommitTransaction { id }).await? {
            Response::TransactionState {
                state: TransactionStatus::Committed,
                ..
            } => Ok(()),
            Response::Error { message, .. } => Err(Error::Query(message)),
            other => Err(unexpected(&other)),
        }
    }

    /// Roll back the active transaction on this connection.
    pub async fn rollback(&mut self) -> Result<(), Error> {
        let id = self.next_id;
        self.next_id += 1;
        match self.exchange(&Request::RollbackTransaction { id }).await? {
            Response::TransactionState {
                state: TransactionStatus::RolledBack,
                ..
            } => Ok(()),
            Response::Error { message, .. } => Err(Error::Query(message)),
            other => Err(unexpected(&other)),
        }
    }

    /// Check that the server is alive without running SQL.
    pub async fn ping(&mut self) -> Result<(), Error> {
        match self.exchange(&Request::Ping).await? {
            Response::Pong => Ok(()),
            other => Err(unexpected(&other)),
        }
    }

    /// Ask the server to stop the statement with this identifier.
    pub async fn cancel(&mut self, id: u64) -> Result<bool, Error> {
        match self.exchange(&Request::Cancel { id }).await? {
            Response::Cancelled { found, .. } => Ok(found),
            other => Err(unexpected(&other)),
        }
    }

    /// The identifier the next statement will use.
    pub fn next_id(&self) -> u64 {
        self.next_id
    }
}

struct AsyncPoolInner {
    options: Options,
    idle: Mutex<Vec<AsyncClient>>,
    permits: Option<Arc<Semaphore>>,
    open: AtomicUsize,
    max_open: usize,
    max_idle: usize,
}

impl Drop for AsyncPoolInner {
    fn drop(&mut self) {
        let mut idle = self.idle.lock().unwrap_or_else(|e| e.into_inner());
        idle.clear();
        self.open.store(0, Ordering::Release);
    }
}

/// Asynchronous, bounded, cloneable pool of [`AsyncClient`] connections.
///
/// Concurrency is bounded by a fair Tokio semaphore so callers wait cleanly
/// when `max_open` connections are busy without blocking worker threads.
#[derive(Clone)]
pub struct AsyncPool {
    inner: Arc<AsyncPoolInner>,
}

/// RAII lease for one pooled [`AsyncClient`].
///
/// Returns healthy connections to the pool on [`Drop`], or discards broken
/// connections marked dirty while always releasing the semaphore permit.
pub struct PooledAsyncClient {
    pool: Arc<AsyncPoolInner>,
    client: Option<AsyncClient>,
    _permit: Option<OwnedSemaphorePermit>,
    dirty: bool,
}

impl PooledAsyncClient {
    /// Mark this connection as broken or dirty so it will be closed rather than reused on drop.
    pub fn mark_dirty(&mut self) {
        self.dirty = true;
    }

    /// Discard this connection immediately without returning it to the idle pool.
    pub fn discard(mut self) {
        self.dirty = true;
    }
}

pub(crate) fn finish_pooled<T>(guard: &mut PooledAsyncClient, res: &Result<T, Error>) {
    if res.as_ref().is_err_and(is_transport_error) {
        guard.mark_dirty();
    }
}

impl Deref for PooledAsyncClient {
    type Target = AsyncClient;

    fn deref(&self) -> &Self::Target {
        self.client
            .as_ref()
            .expect("pooled async client taken only on Drop")
    }
}

impl DerefMut for PooledAsyncClient {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.client
            .as_mut()
            .expect("pooled async client taken only on Drop")
    }
}

impl Drop for PooledAsyncClient {
    fn drop(&mut self) {
        if let Some(client) = self.client.take() {
            if self.dirty {
                drop(client);
                self.pool.open.fetch_sub(1, Ordering::AcqRel);
                return;
            }
            let mut idle = self.pool.idle.lock().unwrap_or_else(|e| e.into_inner());
            if self.pool.max_idle > 0 && idle.len() >= self.pool.max_idle {
                drop(idle);
                drop(client);
                self.pool.open.fetch_sub(1, Ordering::AcqRel);
            } else {
                idle.push(client);
            }
        }
    }
}

impl AsyncPool {
    /// Create an async connection pool from a `spyddb://` or `spydwire://` DSN.
    pub fn new(dsn: &str, max_open: usize, max_idle: usize) -> Result<Self, Error> {
        Ok(Self::with_options(Options::parse(dsn)?, max_open, max_idle))
    }

    /// Create an async connection pool from explicit [`Options`].
    pub fn with_options(options: Options, max_open: usize, max_idle: usize) -> Self {
        let permits = if max_open > 0 {
            Some(Arc::new(Semaphore::new(max_open)))
        } else {
            None
        };
        Self {
            inner: Arc::new(AsyncPoolInner {
                options,
                idle: Mutex::new(Vec::new()),
                permits,
                open: AtomicUsize::new(0),
                max_open,
                max_idle,
            }),
        }
    }

    /// Acquire a pooled connection, waiting asynchronously if `max_open` connections are in use.
    pub async fn acquire(&self) -> Result<PooledAsyncClient, Error> {
        let permit = match (&self.inner.permits, self.inner.options.timeout) {
            (Some(sem), Some(limit)) if !limit.is_zero() => {
                match tokio::time::timeout(limit, sem.clone().acquire_owned()).await {
                    Ok(Ok(p)) => Some(p),
                    Ok(Err(_)) => return Err(Error::Protocol("connection pool closed".to_owned())),
                    Err(_) => {
                        return Err(Error::Protocol(format!(
                            "timed out waiting for a pooled connection (max_open={})",
                            self.inner.max_open
                        )));
                    }
                }
            }
            (Some(sem), _) => {
                let p = sem
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| Error::Protocol("connection pool closed".to_owned()))?;
                Some(p)
            }
            (None, _) => None,
        };

        let existing = {
            let mut idle = self.inner.idle.lock().unwrap_or_else(|e| e.into_inner());
            idle.pop()
        };
        let client = match existing {
            Some(client) => client,
            None => {
                let client = AsyncClient::open(self.inner.options.clone()).await?;
                self.inner.open.fetch_add(1, Ordering::AcqRel);
                client
            }
        };

        Ok(PooledAsyncClient {
            pool: Arc::clone(&self.inner),
            client: Some(client),
            _permit: permit,
            dirty: false,
        })
    }

    /// Check out a pooled connection for one async operation, discarding it on transport errors.
    pub async fn with_client<T, F>(&self, f: F) -> Result<T, Error>
    where
        F: for<'a> FnOnce(
            &'a mut AsyncClient,
        ) -> Pin<Box<dyn Future<Output = Result<T, Error>> + Send + 'a>>,
    {
        let mut guard = self.acquire().await?;
        let outcome = f(&mut guard).await;
        finish_pooled(&mut guard, &outcome);
        outcome
    }

    /// Ping the server on a pooled connection.
    pub async fn ping(&self) -> Result<(), Error> {
        let mut guard = self.acquire().await?;
        let outcome = guard.ping().await;
        finish_pooled(&mut guard, &outcome);
        outcome
    }

    /// Run a read on a pooled connection.
    pub async fn query(&self, sql: &str, parameters: &[Value]) -> Result<Vec<Vec<Value>>, Error> {
        let mut guard = self.acquire().await?;
        let outcome = guard.query(sql, parameters).await;
        finish_pooled(&mut guard, &outcome);
        outcome
    }

    /// Run a read with column metadata on a pooled connection.
    pub async fn query_with_columns(
        &self,
        sql: &str,
        parameters: &[Value],
    ) -> Result<(Vec<Column>, Vec<Vec<Value>>), Error> {
        let mut guard = self.acquire().await?;
        let outcome = guard.query_with_columns(sql, parameters).await;
        finish_pooled(&mut guard, &outcome);
        outcome
    }

    /// Run a write on a pooled connection.
    pub async fn execute(&self, sql: &str, parameters: &[Value]) -> Result<u64, Error> {
        let mut guard = self.acquire().await?;
        let outcome = guard.execute(sql, parameters).await;
        finish_pooled(&mut guard, &outcome);
        outcome
    }

    /// Prepare a statement on a pooled connection.
    pub async fn prepare(&self, sql: &str) -> Result<PreparedStatement, Error> {
        let mut guard = self.acquire().await?;
        let outcome = guard.prepare(sql).await;
        finish_pooled(&mut guard, &outcome);
        outcome
    }

    /// Execute a prepared statement on a pooled connection.
    pub async fn execute_prepared(
        &self,
        statement_id: u64,
        parameters: &[Value],
    ) -> Result<Response, Error> {
        let mut guard = self.acquire().await?;
        let outcome = guard.execute_prepared(statement_id, parameters).await;
        finish_pooled(&mut guard, &outcome);
        outcome
    }

    /// Close a prepared statement on a pooled connection.
    pub async fn close_prepared(&self, statement_id: u64) -> Result<bool, Error> {
        let mut guard = self.acquire().await?;
        let outcome = guard.close_prepared(statement_id).await;
        finish_pooled(&mut guard, &outcome);
        outcome
    }

    /// Current count of open connections (idle or checked out).
    pub fn open(&self) -> usize {
        self.inner.open.load(Ordering::Acquire)
    }

    /// Current count of idle connections waiting in the pool.
    pub fn idle(&self) -> usize {
        self.inner
            .idle
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use spyd_wire::decode_request_v2;
    use tokio::net::TcpListener;

    async fn spawn_mock_spd2_server(max_conns: usize) -> std::net::SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            for _ in 0..max_conns {
                let (stream, _) = match listener.accept().await {
                    Ok(conn) => conn,
                    Err(_) => break,
                };
                tokio::spawn(async move {
                    let mut reader = BufReader::new(stream);
                    let mut in_buf = Vec::with_capacity(256);
                    let mut out_buf = Vec::with_capacity(256);
                    loop {
                        let Ok(fmt) = read_frame(&mut reader, 1024 * 1024, &mut in_buf).await
                        else {
                            break;
                        };
                        assert_eq!(fmt, WireFormat::Binary);
                        let req = decode_request_v2(&in_buf).unwrap();
                        let resp = match req {
                            Request::Authenticate { .. } | Request::AuthenticatePassword { .. } => {
                                Response::Authenticated {
                                    user: "app".to_owned(),
                                }
                            }
                            Request::Ping => Response::Pong,
                            Request::Query { id, parameters, .. } => Response::Result {
                                id,
                                columns: vec![Column {
                                    name: "val".to_owned(),
                                    data_type: "U64".to_owned(),
                                }],
                                rows: vec![parameters],
                                affected: 0,
                                message: None,
                            },
                            other => panic!("unexpected request in mock server: {other:?}"),
                        };
                        out_buf.clear();
                        out_buf.resize(HEADER_BYTES, 0);
                        spyd_wire::binary::encode_response_into(&mut out_buf, &resp).unwrap();
                        if write_frame(reader.get_mut(), WireFormat::Binary, &mut out_buf)
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                });
            }
        });
        addr
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn async_client_spd2_roundtrip_and_pool_semaphore_backpressure() {
        let addr = spawn_mock_spd2_server(4).await;
        let dsn = format!("spydwire://app:secret@{addr}");

        let mut single = AsyncClient::connect(&dsn).await.unwrap();
        single.ping().await.unwrap();
        let rows = single
            .query("echo", &[Value::U64(42)])
            .await
            .unwrap();
        assert_eq!(rows, vec![vec![Value::U64(42)]]);
        drop(single);

        // Pool capped at 2 connections serving 6 concurrent tasks without dropping or deadlocking.
        let pool = AsyncPool::new(&dsn, 2, 2).unwrap();
        let mut handles = Vec::new();
        for idx in 0..6u64 {
            let p = pool.clone();
            handles.push(tokio::spawn(async move {
                let res = p.query("echo", &[Value::U64(idx)]).await.unwrap();
                assert_eq!(res, vec![vec![Value::U64(idx)]]);
            }));
        }
        for handle in handles {
            handle.await.unwrap();
        }
        assert!(pool.open() <= 2);
        assert!(pool.idle() <= 2);

        // Dirty discard evicts the connection instead of caching it in `idle`.
        {
            let mut guard = pool.acquire().await.unwrap();
            guard.mark_dirty();
        }
        assert!(pool.open() <= 1);
    }
}
