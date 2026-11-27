//! PostgreSQL wire protocol v3 listener.
//!
//! The listener authenticates with the existing token table (the PostgreSQL
//! password is the token), maps the selected [`ClientIdentity`] to an engine
//! [`Session`], and runs SQL through [`crate::sql`]. The protocol supports the
//! simple and extended query flows used by psql, psycopg, SQLAlchemy, Prisma,
//! and JDBC. Unsupported protocol features return a PostgreSQL SQLSTATE rather
//! than a silently wrong result.

use std::collections::{HashMap, HashSet};
use std::fs::{self, OpenOptions};
use std::io::{self, Read, Write};
use std::net::{IpAddr, SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, Sender, SyncSender};
use std::thread::{self, JoinHandle};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use chrono::{DateTime, NaiveDate, TimeZone, Utc};
use parking_lot::RwLock;
use rustls::ServerConnection;
use rustls::StreamOwned;
use spyd_core::SpydError;
use spyd_core::SpydResult;
use spyd_core::types::datum::{DataType, Value};
use spyd_query::security::Session;
use spyd_query::{CancellationToken, Database, PreparedStatement};

use crate::metrics::Metrics;
use crate::{
    AuthFailureLimiter, ScramIdentity, ServerConfig, TenantUsageMap, WorkloadUsageMap,
    acquire_workload_connection, acquire_workload_query, authenticate_identity, workload_of,
};
use spyd_query::sql::{self, Command, SqlColumn, SqlError};

const MAX_STARTUP_BYTES: usize = 64 * 1024;
const MAX_MESSAGE_BYTES: usize = 64 * 1024 * 1024;
const MAX_COPY_BYTES: usize = 64 * 1024 * 1024;
const READ_TIMEOUT: Duration = Duration::from_secs(300);
const IDLE_NOTIFICATION_POLL: Duration = Duration::from_millis(100);
static COPY_TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);
const SSL_REQUEST: u32 = 80_877_103;
const GSS_REQUEST: u32 = 80_877_104;
const CANCEL_REQUEST: u32 = 80_877_102;
const PROTOCOL_V3: u32 = 196_608;

pub(crate) type PgCancellations = Arc<parking_lot::Mutex<HashMap<(u32, u32), CancellationToken>>>;

pub(crate) struct PgContext {
    pub(crate) databases: Arc<crate::Databases>,
    pub(crate) configuration: Arc<RwLock<ServerConfig>>,
    pub(crate) draining: Arc<AtomicBool>,
    pub(crate) active: Arc<AtomicUsize>,
    pub(crate) metrics: Arc<Metrics>,
    pub(crate) otlp: Option<Arc<crate::otlp::OtlpExporter>>,
    pub(crate) notifications: Arc<NotificationHub>,
    pub(crate) cancellations: PgCancellations,
    pub(crate) tenant_usage: Arc<parking_lot::Mutex<TenantUsageMap>>,
    pub(crate) workload_usage: Arc<parking_lot::Mutex<WorkloadUsageMap>>,
    pub(crate) auth_limiter: Arc<parking_lot::Mutex<AuthFailureLimiter>>,
    pub(crate) allowlist: Arc<crate::NetworkAllowlist>,
    pub(crate) identity: crate::Identity,
    /// The bounded pool every statement runs through, shared with the other
    /// listeners because they are the same work on the same cores.
    pub(crate) pool: Arc<spyd_query::pool::StatementPool>,
}

const MAX_NOTIFICATION_CHANNEL_BYTES: usize = 63;
const MAX_NOTIFICATION_PAYLOAD_BYTES: usize = 8000;
const MAX_LISTENS_PER_CONNECTION: usize = 256;
const MAX_PENDING_NOTIFICATIONS: usize = 1024;

#[derive(Clone)]
struct Notification {
    channel: String,
    payload: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct NotificationKey {
    database: String,
    tenant: Option<u64>,
    channel: String,
}

struct NotificationListener {
    id: u32,
    sender: Sender<Notification>,
}

#[derive(Default)]
pub(crate) struct NotificationHub {
    listeners: parking_lot::Mutex<HashMap<NotificationKey, Vec<NotificationListener>>>,
}

impl NotificationHub {
    fn subscribe(&self, id: u32, key: NotificationKey, sender: Sender<Notification>) {
        let mut listeners = self.listeners.lock();
        let entries = listeners.entry(key).or_default();
        if entries.iter().all(|entry| entry.id != id) {
            entries.push(NotificationListener { id, sender });
        }
    }

    fn unsubscribe(&self, id: u32, database: &str, tenant: Option<u64>, channel: Option<&str>) {
        let mut listeners = self.listeners.lock();
        match channel {
            Some(channel) => {
                let key = NotificationKey {
                    database: database.to_owned(),
                    tenant,
                    channel: channel.to_owned(),
                };
                if let Some(entries) = listeners.get_mut(&key) {
                    entries.retain(|entry| entry.id != id);
                    if entries.is_empty() {
                        listeners.remove(&key);
                    }
                }
            }
            None => {
                for (key, entries) in listeners.iter_mut() {
                    if key.database == database && key.tenant == tenant {
                        entries.retain(|entry| entry.id != id);
                    }
                }
                listeners.retain(|_, entries| !entries.is_empty());
            }
        }
    }

    fn notify(&self, key: &NotificationKey, payload: &str) {
        let mut listeners = self.listeners.lock();
        if let Some(entries) = listeners.get_mut(key) {
            entries.retain(|entry| {
                entry
                    .sender
                    .send(Notification {
                        channel: key.channel.clone(),
                        payload: payload.to_owned(),
                    })
                    .is_ok()
            });
            if entries.is_empty() {
                listeners.remove(key);
            }
        }
    }

    fn remove(&self, id: u32) {
        let mut listeners = self.listeners.lock();
        for entries in listeners.values_mut() {
            entries.retain(|entry| entry.id != id);
        }
        listeners.retain(|_, entries| !entries.is_empty());
    }
}

pub(crate) fn start(
    bind: &str,
    tls: Option<Arc<rustls::ServerConfig>>,
    context: PgContext,
    maximum_connections: usize,
) -> Result<(SocketAddr, JoinHandle<()>), SpydError> {
    let address = bind
        .to_socket_addrs()
        .map_err(|error| {
            SpydError::InvalidArgument(format!("the PostgreSQL bind address is invalid: {error}"))
        })?
        .next()
        .ok_or_else(|| {
            SpydError::InvalidArgument("the PostgreSQL bind address resolves to nothing".to_owned())
        })?;
    if !address.ip().is_loopback() && tls.is_none() {
        return Err(SpydError::InvalidArgument(
            "plaintext PostgreSQL wire is only allowed on a loopback address".to_owned(),
        ));
    }
    let listener = TcpListener::bind(address).map_err(SpydError::Io)?;
    listener.set_nonblocking(true).map_err(SpydError::Io)?;
    let address = listener.local_addr().map_err(SpydError::Io)?;
    let context = Arc::new(context);
    let thread = thread::Builder::new()
        .name("spyd-pgwire-accept".to_owned())
        .spawn(move || accept_loop(listener, context, tls, maximum_connections))
        .map_err(|error| {
            SpydError::Internal(format!("the PostgreSQL listener cannot start: {error}"))
        })?;
    Ok((address, thread))
}

fn accept_loop(
    listener: TcpListener,
    context: Arc<PgContext>,
    tls: Option<Arc<rustls::ServerConfig>>,
    maximum_connections: usize,
) {
    let mut next_connection = 1u64;
    loop {
        if context.draining.load(Ordering::Acquire) {
            break;
        }
        match listener.accept() {
            Ok((stream, peer)) => {
                if !context.allowlist.allows(peer.ip()) {
                    drop(stream);
                    continue;
                }
                if context.active.load(Ordering::Acquire) >= maximum_connections {
                    drop(stream);
                    continue;
                }
                let context = Arc::clone(&context);
                let tls = tls.clone();
                let connection_id = next_connection;
                next_connection = next_connection.wrapping_add(1);
                let _ = thread::Builder::new()
                    .name("spyd-pgwire-connection".to_owned())
                    .spawn(move || {
                        let _guard = crate::ActiveGuard::new(&context.active, &context.metrics);
                        let result = catch_unwind(AssertUnwindSafe(|| {
                            serve(stream, peer, tls, context, connection_id);
                        }));
                        if result.is_err() {}
                    });
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(2));
            }
            Err(_) => break,
        }
    }
}

enum Wire {
    Plain(TcpStream),
    Tls(Box<StreamOwned<ServerConnection, TcpStream>>),
}

impl Read for Wire {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        match self {
            Wire::Plain(stream) => stream.read(buffer),
            Wire::Tls(stream) => stream.read(buffer),
        }
    }
}

impl Write for Wire {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        match self {
            Wire::Plain(stream) => stream.write(buffer),
            Wire::Tls(stream) => stream.write(buffer),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Wire::Plain(stream) => stream.flush(),
            Wire::Tls(stream) => stream.flush(),
        }
    }
}

enum TxStreamEvent {
    Columns(Vec<spyd_query::ResultColumn>),
    Row(Vec<Value>),
    Streamed(spyd_query::QueryResult),
    Materialized(spyd_query::QueryResult),
    Error(SpydError),
}

enum TxExecutionOutcome {
    Streamed(spyd_query::QueryResult),
    Materialized(spyd_query::QueryResult),
}

struct TxStreamSink<'a> {
    events: &'a SyncSender<TxStreamEvent>,
}

impl spyd_query::QueryStreamSink for TxStreamSink<'_> {
    fn columns(&mut self, columns: &[spyd_query::ResultColumn]) -> SpydResult<()> {
        self.events
            .send(TxStreamEvent::Columns(columns.to_vec()))
            .map_err(|_| {
                SpydError::Io(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "the pgwire stream closed",
                ))
            })
    }

    fn row(&mut self, row: &[Value]) -> SpydResult<()> {
        self.events
            .send(TxStreamEvent::Row(row.to_vec()))
            .map_err(|_| {
                SpydError::Io(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "the pgwire stream closed",
                ))
            })
    }
}

enum TxCommand {
    Execute {
        source: String,
        parameters: Vec<Value>,
        session: Box<Session>,
        cancellation: Option<CancellationToken>,
        reply: Sender<SpydResult<spyd_query::QueryResult>>,
    },
    ExecuteStream {
        source: String,
        parameters: Vec<Value>,
        session: Box<Session>,
        cancellation: Option<CancellationToken>,
        events: SyncSender<TxStreamEvent>,
    },
    Commit(Sender<SpydResult<()>>),
    Rollback,
    Savepoint {
        name: String,
        reply: Sender<SpydResult<()>>,
    },
    RollbackToSavepoint {
        name: String,
        reply: Sender<SpydResult<()>>,
    },
    ReleaseSavepoint {
        name: String,
        reply: Sender<SpydResult<()>>,
    },
}

struct TxHandle {
    commands: Sender<TxCommand>,
    thread: Option<thread::JoinHandle<()>>,
}

impl TxHandle {
    fn start(database: Arc<Database>) -> TxHandle {
        let (commands, receiver) = mpsc::channel();
        let thread = thread::Builder::new()
            .name("spyd-pgwire-transaction".to_owned())
            .spawn(move || {
                let mut transaction = database.begin();
                while let Ok(command) = receiver.recv() {
                    match command {
                        TxCommand::Execute {
                            source,
                            parameters,
                            session,
                            cancellation,
                            reply,
                        } => {
                            let result = transaction.execute_with_cancellation(
                                session.as_ref(),
                                &source,
                                &parameters,
                                cancellation.as_ref(),
                            );
                            let _ = reply.send(result);
                        }
                        TxCommand::ExecuteStream {
                            source,
                            parameters,
                            session,
                            cancellation,
                            events,
                        } => {
                            let mut sink = TxStreamSink { events: &events };
                            let result = transaction.execute_with_stream(
                                session.as_ref(),
                                &source,
                                &parameters,
                                cancellation.as_ref(),
                                &mut sink,
                            );
                            let event = match result {
                                Ok(Some(result)) => TxStreamEvent::Streamed(result),
                                Ok(None) => {
                                    match transaction.execute_with_cancellation(
                                        session.as_ref(),
                                        &source,
                                        &parameters,
                                        cancellation.as_ref(),
                                    ) {
                                        Ok(result) => TxStreamEvent::Materialized(result),
                                        Err(error) => TxStreamEvent::Error(error),
                                    }
                                }
                                Err(error) => TxStreamEvent::Error(error),
                            };
                            let _ = events.send(event);
                        }
                        TxCommand::Commit(reply) => {
                            let result = transaction.commit();
                            let _ = reply.send(result);
                            break;
                        }
                        TxCommand::Rollback => {
                            drop(transaction);
                            break;
                        }
                        TxCommand::Savepoint { name, reply } => {
                            let result = transaction.savepoint(&name);
                            let _ = reply.send(result);
                        }
                        TxCommand::RollbackToSavepoint { name, reply } => {
                            let result = transaction.rollback_to(&name);
                            let _ = reply.send(result);
                        }
                        TxCommand::ReleaseSavepoint { name, reply } => {
                            let result = transaction.release_savepoint(&name);
                            let _ = reply.send(result);
                        }
                    }
                }
            })
            .expect("the transaction thread starts");
        TxHandle {
            commands,
            thread: Some(thread),
        }
    }

    fn execute(
        &self,
        session: &Session,
        source: &str,
        parameters: &[Value],
        cancellation: Option<&CancellationToken>,
    ) -> SpydResult<spyd_query::QueryResult> {
        let (reply, response) = mpsc::channel();
        self.commands
            .send(TxCommand::Execute {
                source: source.to_owned(),
                parameters: parameters.to_vec(),
                session: Box::new(session.clone()),
                cancellation: cancellation.cloned(),
                reply,
            })
            .map_err(|_| SpydError::Internal("the transaction thread stopped".to_owned()))?;
        response
            .recv()
            .map_err(|_| SpydError::Internal("the transaction thread stopped".to_owned()))?
    }

    fn execute_stream(
        &self,
        session: &Session,
        source: &str,
        parameters: &[Value],
        cancellation: Option<&CancellationToken>,
        events: SyncSender<TxStreamEvent>,
    ) -> SpydResult<()> {
        self.commands
            .send(TxCommand::ExecuteStream {
                source: source.to_owned(),
                parameters: parameters.to_vec(),
                session: Box::new(session.clone()),
                cancellation: cancellation.cloned(),
                events,
            })
            .map_err(|_| SpydError::Internal("the transaction thread stopped".to_owned()))
    }

    fn savepoint(&self, name: &str) -> SpydResult<()> {
        let (reply, response) = mpsc::channel();
        self.commands
            .send(TxCommand::Savepoint {
                name: name.to_owned(),
                reply,
            })
            .map_err(|_| SpydError::Internal("the transaction thread stopped".to_owned()))?;
        response
            .recv()
            .map_err(|_| SpydError::Internal("the transaction thread stopped".to_owned()))?
    }

    fn rollback_to_savepoint(&self, name: &str) -> SpydResult<()> {
        let (reply, response) = mpsc::channel();
        self.commands
            .send(TxCommand::RollbackToSavepoint {
                name: name.to_owned(),
                reply,
            })
            .map_err(|_| SpydError::Internal("the transaction thread stopped".to_owned()))?;
        response
            .recv()
            .map_err(|_| SpydError::Internal("the transaction thread stopped".to_owned()))?
    }

    fn release_savepoint(&self, name: &str) -> SpydResult<()> {
        let (reply, response) = mpsc::channel();
        self.commands
            .send(TxCommand::ReleaseSavepoint {
                name: name.to_owned(),
                reply,
            })
            .map_err(|_| SpydError::Internal("the transaction thread stopped".to_owned()))?;
        response
            .recv()
            .map_err(|_| SpydError::Internal("the transaction thread stopped".to_owned()))?
    }

    fn commit(mut self) -> SpydResult<()> {
        let (reply, response) = mpsc::channel();
        self.commands
            .send(TxCommand::Commit(reply))
            .map_err(|_| SpydError::Internal("the transaction thread stopped".to_owned()))?;
        let result = response
            .recv()
            .map_err(|_| SpydError::Internal("the transaction thread stopped".to_owned()))?;
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
        result
    }

    fn rollback(mut self) {
        let _ = self.commands.send(TxCommand::Rollback);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

struct Connection {
    wire: Wire,
    database: Arc<Database>,
    databases: Arc<crate::Databases>,
    /// The pool a statement waits in before it runs.
    pool: Arc<spyd_query::pool::StatementPool>,
    session: Session,
    transaction: u8,
    replica_epoch: Option<u64>,
    transaction_handle: Option<TxHandle>,
    workload_usage: Arc<parking_lot::Mutex<WorkloadUsageMap>>,
    configuration: Arc<RwLock<ServerConfig>>,
    otlp: Option<Arc<crate::otlp::OtlpExporter>>,
    _tenant_guard: Option<crate::TenantConnectionGuard>,
    _workload_guard: Option<crate::WorkloadConnectionGuard>,
    statements: HashMap<String, StoredStatement>,
    portals: HashMap<String, Portal>,
    copy_in: Option<CopyIn>,
    cursors: HashMap<String, CursorRows>,
    notifications: Arc<NotificationHub>,
    notification_receiver: Receiver<Notification>,
    notification_sender: Sender<Notification>,
    listened: HashSet<String>,
    pending_notifications: Vec<(String, String)>,
    backend_pid: u32,
    backend_secret: u32,
    cancellations: PgCancellations,
    closed: bool,
}

struct CursorRows {
    columns: Vec<SqlColumn>,
    rows: Vec<Vec<Value>>,
    position: usize,
}

struct CopyIn {
    table: String,
    columns: Vec<sql::CopyColumn>,
    format: sql::CopyFormat,
    header: bool,
    data: Vec<u8>,
}

impl CopyIn {
    /// The format's name, for a message that says which input it refused.
    fn format_name(&self) -> &'static str {
        match self.format {
            sql::CopyFormat::Csv => "CSV",
            sql::CopyFormat::Json => "JSON",
            sql::CopyFormat::Parquet => "Parquet",
            sql::CopyFormat::Orc => "ORC",
            sql::CopyFormat::Avro => "Avro",
            sql::CopyFormat::Arrow => "Arrow",
            sql::CopyFormat::Protobuf => "Protobuf",
        }
    }
}

struct StreamSink<'a> {
    wire: &'a mut Wire,
    columns: Vec<SqlColumn>,
    formats: Vec<i16>,
    send_description: bool,
}

struct ActiveCancellation {
    cancellations: PgCancellations,
    key: (u32, u32),
}

impl Drop for ActiveCancellation {
    fn drop(&mut self) {
        self.cancellations.lock().remove(&self.key);
    }
}

fn stream_error(error: SqlError) -> SpydError {
    SpydError::Io(io::Error::other(error.message))
}

impl spyd_query::QueryStreamSink for StreamSink<'_> {
    fn columns(&mut self, columns: &[spyd_query::ResultColumn]) -> SpydResult<()> {
        self.columns = columns
            .iter()
            .map(|column| SqlColumn {
                name: column.name.clone(),
                data_type: column.data_type.clone(),
            })
            .collect();
        self.formats = resolve_formats(&self.formats, self.columns.len());
        if self.send_description {
            row_description(self.wire, &self.columns, &self.formats).map_err(stream_error)?;
        }
        Ok(())
    }

    fn row(&mut self, row: &[Value]) -> SpydResult<()> {
        data_row(self.wire, row, &self.columns, &self.formats).map_err(stream_error)
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.notifications.remove(self.backend_pid);
        if let Some(handle) = self.transaction_handle.take() {
            handle.rollback();
        }
    }
}

struct StoredStatement {
    command: StoredCommand,
    parameter_oids: Vec<u32>,
    parameter_types: Vec<Option<DataType>>,
}

#[allow(clippy::large_enum_variant)]
enum StoredCommand {
    Spyd {
        source: String,
        prepared: PreparedStatement,
    },
    Catalog(String),
    Rows {
        columns: Vec<SqlColumn>,
        rows: Vec<Vec<Value>>,
        tag: String,
    },
    Control(Control),
}

#[derive(Clone)]
enum Control {
    Begin(Option<sql::IsolationLevel>),
    Commit,
    Rollback,
    Savepoint(String),
    RollbackToSavepoint(String),
    ReleaseSavepoint(String),
    Set,
    SetSearchPath(Vec<String>),
    SetTransaction {
        isolation: sql::IsolationLevel,
        session: bool,
    },
    CreateDatabase {
        name: String,
        if_not_exists: bool,
    },
    DropDatabase {
        name: String,
        if_exists: bool,
    },
    Empty(&'static str),
}

struct Portal {
    statement: String,
    parameters: Vec<Value>,
    result_formats: Vec<i16>,
    described: bool,
    suspended: Option<SuspendedPortal>,
    stream: Option<StreamingPortal>,
}

struct StreamingPortal {
    source: String,
    parameters: Vec<Value>,
    position: usize,
}

struct SuspendedPortal {
    columns: Vec<SqlColumn>,
    rows: Vec<Vec<Value>>,
    position: usize,
    tag: String,
}

fn serve(
    stream: TcpStream,
    peer: SocketAddr,
    tls: Option<Arc<rustls::ServerConfig>>,
    context: Arc<PgContext>,
    connection_id: u64,
) {
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(READ_TIMEOUT));
    let _ = stream.set_write_timeout(Some(READ_TIMEOUT));
    let mut connection = match startup(stream, peer.ip(), tls, context, connection_id) {
        Ok(Some(connection)) => connection,
        Ok(None) => return,
        Err(error) => {
            let _ = writeln!(io::stderr(), "pgwire startup failed: {error}");
            return;
        }
    };
    loop {
        if connection.closed {
            break;
        }
        if let Err(error) =
            check_replication_session(&connection.database, &mut connection.replica_epoch)
        {
            let _ = connection.send_error("57P03", &error.to_string());
            break;
        }
        if connection.drain_notifications().is_err() {
            break;
        }
        let message = if connection.listened.is_empty() {
            if connection
                .wire
                .set_read_timeout(Some(READ_TIMEOUT))
                .is_err()
            {
                break;
            }
            match read_message(&mut connection.wire) {
                Ok(Some(message)) => message,
                Ok(None) | Err(_) => break,
            }
        } else {
            match read_message_when_idle(&mut connection.wire, IDLE_NOTIFICATION_POLL, READ_TIMEOUT)
            {
                Ok(WireRead::Message(kind, body)) => (kind, body),
                Ok(WireRead::Idle) => continue,
                Ok(WireRead::Closed) | Err(_) => break,
            }
        };
        if connection.closed {
            break;
        }
        if let Err(error) = connection.handle(message) {
            let _ = connection.send_error("08006", &error.to_string());
            break;
        }
    }
}

fn startup(
    stream: TcpStream,
    peer: IpAddr,
    tls: Option<Arc<rustls::ServerConfig>>,
    context: Arc<PgContext>,
    connection_id: u64,
) -> Result<Option<Connection>, SpydError> {
    let mut wire = Wire::Plain(stream);
    let body = read_startup_body(&mut wire)?;
    let (protocol, payload) = split_u32(&body)?;
    if protocol == SSL_REQUEST {
        if let Some(tls) = tls {
            wire.write_all(b"S").map_err(SpydError::Io)?;
            let connection = ServerConnection::new(tls).map_err(|error| {
                SpydError::Internal(format!("the PostgreSQL TLS listener cannot start: {error}"))
            })?;
            wire = Wire::Tls(Box::new(StreamOwned::new(
                connection,
                match wire {
                    Wire::Plain(stream) => stream,
                    Wire::Tls(_) => unreachable!(),
                },
            )));
        } else {
            wire.write_all(b"N").map_err(SpydError::Io)?;
        }
        let body = read_startup_body(&mut wire)?;
        let (protocol, payload) = split_u32(&body)?;
        return startup_authenticated(wire, peer, context, connection_id, protocol, payload);
    }
    if protocol == GSS_REQUEST {
        // GSSAPI *encryption* is refused: confidentiality is the TLS
        // listener's job, and turning it on here would create a second,
        // unreviewed transport. GSSAPI *authentication* is a separate
        // negotiation and is offered below when a Kerberos provider exists.
        wire.write_all(b"N").map_err(SpydError::Io)?;
        let body = read_startup_body(&mut wire)?;
        let (protocol, payload) = split_u32(&body)?;
        return startup_authenticated(wire, peer, context, connection_id, protocol, payload);
    }
    if protocol == CANCEL_REQUEST {
        cancel_request(&context, &payload);
        return Ok(None);
    }
    startup_authenticated(wire, peer, context, connection_id, protocol, payload)
}

fn startup_authenticated(
    mut wire: Wire,
    peer: IpAddr,
    context: Arc<PgContext>,
    _connection_id: u64,
    protocol: u32,
    payload: Vec<u8>,
) -> Result<Option<Connection>, SpydError> {
    if protocol != PROTOCOL_V3 {
        send_error_raw(
            &mut wire,
            "08P01",
            "unsupported PostgreSQL protocol version",
        )?;
        return Ok(None);
    }
    let parameters = parse_startup_parameters(&payload)?;
    let user = parameters
        .get("user")
        .cloned()
        .ok_or_else(|| SpydError::InvalidArgument("startup has no user".to_owned()))?;

    let (token_identity, scram_identity, kerberos_configured, ldap_configured) = {
        let config = context.configuration.read();
        (
            config
                .tokens
                .iter()
                .find(|identity| identity.user == user)
                .cloned(),
            config
                .scram
                .iter()
                .find(|identity| identity.user == user)
                .cloned(),
            !config.identity.kerberos.is_empty(),
            !config.identity.ldap.is_empty(),
        )
    };
    // Kerberos is offered when the client asks for it with the
    // `spyd_auth=gssapi` startup parameter, or when the user has no local
    // credential at all and a Kerberos provider is configured. The second rule
    // only *adds* a path where none existed; it never weakens the password
    // exchange for a user who has one.
    let kerberos = kerberos_configured
        && (parameters
            .get("spyd_auth")
            .is_some_and(|mechanism| mechanism.eq_ignore_ascii_case("gssapi"))
            || (token_identity.is_none() && scram_identity.is_none()));

    let (mut session, tenant) = if kerberos {
        match kerberos_authenticate(&mut wire, &context, peer)? {
            Some(identity) => (identity.session(), identity.tenant),
            None => {
                failed_auth(&mut wire, &context, peer)?;
                return Ok(None);
            }
        }
    } else if let Some(scram) = scram_identity {
        match scram_authenticate(&mut wire, &user, &scram) {
            Ok(()) => (scram_session(&scram), scram.tenant),
            Err(()) => {
                failed_auth(&mut wire, &context, peer)?;
                return Ok(None);
            }
        }
    } else if let Some(identity) = token_identity {
        // The PostgreSQL password is the static token for a local user.
        send_message(&mut wire, b'R', &auth_code(3))?;
        let password = read_password_message(&mut wire, &context, peer)?;
        let Some(password) = password else {
            return Ok(None);
        };
        let matched = authenticate_identity(
            &context.configuration,
            Some(&context.identity),
            &user,
            &password,
        );
        if std::env::var_os("PGWIRE_DEBUG").is_some() {
            let users: Vec<String> = context
                .configuration
                .read()
                .tokens
                .iter()
                .map(|identity| format!("{}/{}", identity.user, identity.token.len()))
                .collect();
            eprintln!(
                "PGWIRE user={:?} password_len={} configured={users:?} matched={}",
                user,
                password.len(),
                matched.is_some()
            );
        }
        if matched.is_none() {
            failed_auth(&mut wire, &context, peer)?;
            return Ok(None);
        }
        (identity.session(), identity.tenant)
    } else if ldap_configured {
        // A directory user has no local credential: the PostgreSQL password is
        // the directory password, checked by an LDAP bind as that user.
        send_message(&mut wire, b'R', &auth_code(3))?;
        let password = read_password_message(&mut wire, &context, peer)?;
        let Some(password) = password else {
            return Ok(None);
        };
        let Some(identity) =
            crate::authenticate_directory(Some(&context.identity), &user, &password)
        else {
            failed_auth(&mut wire, &context, peer)?;
            return Ok(None);
        };
        (identity.session(), identity.tenant)
    } else {
        failed_auth(&mut wire, &context, peer)?;
        return Ok(None);
    };
    context.auth_limiter.lock().succeeded(peer);
    let session_is_system = session.is_system();

    let database_name = parameters
        .get("database")
        .filter(|name| !name.is_empty())
        .map(String::as_str)
        .unwrap_or_else(|| context.databases.default_name());
    let Some(database) = context.databases.database_for(database_name) else {
        send_error_raw(
            &mut wire,
            "3D000",
            &format!("database \"{database_name}\" does not exist"),
        )?;
        return Ok(None);
    };
    session = session.with_database_name(database_name);

    let tenant_guard = if let Some(tenant) = tenant {
        let quotas = context.configuration.read().tenant_quotas.clone();
        match crate::acquire_tenant_connection(&context.tenant_usage, tenant, &quotas) {
            Ok(guard) => guard,
            Err(()) => {
                send_error_raw(&mut wire, "53300", "tenant connection limit reached")?;
                return Ok(None);
            }
        }
    } else {
        None
    };
    let workload_guard = if let Some(workload) = workload_of(&session) {
        let quotas = context.configuration.read().workload_quotas.clone();
        match acquire_workload_connection(&context.workload_usage, workload, &quotas) {
            Ok(guard) => guard,
            Err(()) => {
                send_error_raw(&mut wire, "53300", "workload connection limit reached")?;
                return Ok(None);
            }
        }
    } else {
        None
    };

    send_message(&mut wire, b'R', &auth_code(0))?;
    for (name, value) in [
        ("server_version", "16.0"),
        ("server_encoding", "UTF8"),
        ("client_encoding", "UTF8"),
        ("DateStyle", "ISO, MDY"),
        ("TimeZone", "UTC"),
        ("integer_datetimes", "on"),
        ("standard_conforming_strings", "on"),
        (
            "application_name",
            parameters
                .get("application_name")
                .map(String::as_str)
                .unwrap_or(""),
        ),
        ("is_superuser", if session_is_system { "on" } else { "off" }),
    ] {
        send_parameter_status(&mut wire, name, value)?;
    }
    let mut key = [0u8; 8];
    getrandom::getrandom(&mut key).map_err(|error| SpydError::Internal(error.to_string()))?;
    let backend_pid = u32::from_le_bytes(key[..4].try_into().expect("four bytes"));
    let backend_secret = u32::from_le_bytes(key[4..].try_into().expect("four bytes"));
    let mut key_data = Vec::new();
    key_data.extend_from_slice(&backend_pid.to_be_bytes());
    key_data.extend_from_slice(&backend_secret.to_be_bytes());
    send_message(&mut wire, b'K', &key_data)?;
    send_message(&mut wire, b'Z', b"I")?;

    let (notification_sender, notification_receiver) = mpsc::channel();
    Ok(Some(Connection {
        wire,
        database,
        databases: Arc::clone(&context.databases),
        pool: Arc::clone(&context.pool),
        session,
        transaction: b'I',
        replica_epoch: None,
        transaction_handle: None,
        workload_usage: Arc::clone(&context.workload_usage),
        configuration: Arc::clone(&context.configuration),
        otlp: context.otlp.clone(),
        _tenant_guard: tenant_guard,
        _workload_guard: workload_guard,
        statements: HashMap::new(),
        portals: HashMap::new(),
        copy_in: None,
        cursors: HashMap::new(),
        notifications: Arc::clone(&context.notifications),
        notification_receiver,
        notification_sender,
        listened: HashSet::new(),
        pending_notifications: Vec::new(),
        backend_pid,
        backend_secret,
        cancellations: Arc::clone(&context.cancellations),
        closed: false,
    }))
}

/// Run the GSSAPI authentication exchange: request an AP-REQ with
/// `AuthenticationGSS`, read the `PasswordMessage` that carries it, and accept
/// it. Returns the identity, or `None` when the token does not verify.
fn kerberos_authenticate(
    wire: &mut Wire,
    context: &PgContext,
    _peer: IpAddr,
) -> io::Result<Option<crate::ClientIdentity>> {
    // AuthenticationGSS is message type `R` with code 7 and no payload.
    send_message(wire, b'R', &auth_code(7))?;
    let (kind, body) = read_message(wire)?.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "the client closed during the GSSAPI exchange",
        )
    })?;
    if kind != b'p' {
        return Ok(None);
    }
    // A libpq client terminates the GSS token with the usual trailing NUL.
    let token = body.strip_suffix(&[0]).unwrap_or(&body);
    if token.len() > 256 * 1024 {
        return Ok(None);
    }
    Ok(crate::authenticate_kerberos(Some(&context.identity), token))
}

/// Ask for a cleartext password and read it, bounded. `None` means the client
/// did not send a password message; the caller then fails the same way it fails
/// a wrong password.
fn read_password_message(
    wire: &mut Wire,
    context: &PgContext,
    peer: IpAddr,
) -> Result<Option<String>, SpydError> {
    let (kind, body) = read_message(wire)?.ok_or_else(|| {
        SpydError::InvalidArgument("client closed during authentication".to_owned())
    })?;
    if kind != b'p' || body.len() > 8192 {
        failed_auth(wire, context, peer).map_err(SpydError::Io)?;
        return Ok(None);
    }
    let bytes = body.strip_suffix(&[0]).unwrap_or(&body);
    match std::str::from_utf8(bytes) {
        Ok(password) => Ok(Some(password.to_owned())),
        Err(_) => {
            failed_auth(wire, context, peer).map_err(SpydError::Io)?;
            Ok(None)
        }
    }
}

fn failed_auth(wire: &mut Wire, context: &PgContext, peer: IpAddr) -> io::Result<()> {
    let _ = context.auth_limiter.lock().failed(peer);
    context.metrics.authentication_failed();
    send_error_raw(wire, "28P01", "password authentication failed")
}

fn scram_session(identity: &ScramIdentity) -> Session {
    let mut session = Session::new(identity.user.clone(), identity.roles.clone());
    if let Some(tenant) = identity.tenant {
        session = session.with_tenant(tenant);
    }
    for (name, value) in &identity.attributes {
        session = session.with_attribute(name.clone(), value.clone());
    }
    session
}

fn scram_authenticate(wire: &mut Wire, user: &str, identity: &ScramIdentity) -> Result<(), ()> {
    let mut mechanisms = Vec::new();
    mechanisms.extend_from_slice(&auth_code(10));
    mechanisms.extend_from_slice(b"SCRAM-SHA-256\0\0");
    send_message(wire, b'R', &mechanisms).map_err(|_| ())?;
    let (kind, body) = read_message(wire).map_err(|_| ())?.ok_or(())?;
    if kind != b'p' {
        return Err(());
    }
    let (mechanism, rest) = read_c_string(&body, 0);
    if mechanism != "SCRAM-SHA-256" {
        return Err(());
    }
    if rest.len() < 4 {
        return Err(());
    }
    let length = i32::from_be_bytes(rest[..4].try_into().map_err(|_| ())?) as usize;
    let initial = rest.get(4..4 + length).ok_or(())?;
    let initial = std::str::from_utf8(initial).map_err(|_| ())?;
    let client_first_bare = initial
        .strip_prefix("n,,")
        .or_else(|| initial.strip_prefix("y,,"))
        .ok_or(())?;
    let client_nonce = scram_attribute(client_first_bare, "r").ok_or(())?;
    let client_user = scram_attribute(client_first_bare, "n").ok_or(())?;
    if !client_user.is_empty() && client_user != user {
        return Err(());
    }
    let (salt, iterations) = identity.verifier.salt_and_iterations();
    let server_nonce = crate::scram::random_nonce().map_err(|_| ())?;
    let combined = format!("{client_nonce}{server_nonce}");
    let server_first = format!("r={combined},s={salt},i={iterations}");
    let mut challenge = auth_code(11);
    challenge.extend_from_slice(server_first.as_bytes());
    send_message(wire, b'R', &challenge).map_err(|_| ())?;
    let (kind, body) = read_message(wire).map_err(|_| ())?.ok_or(())?;
    if kind != b'p' {
        return Err(());
    }
    let client_final = std::str::from_utf8(&body).map_err(|_| ())?;
    if scram_attribute(client_final, "c") != Some("biws") {
        return Err(());
    }
    let (without_proof, proof) = client_final.rsplit_once(",p=").ok_or(())?;
    let signature = identity
        .verifier
        .verify(client_first_bare, &server_first, without_proof, proof)
        .map_err(|_| ())?;
    let Some(signature) = signature else {
        return Err(());
    };
    let mut final_message = auth_code(12);
    final_message.extend_from_slice(format!("v={signature}").as_bytes());
    send_message(wire, b'R', &final_message).map_err(|_| ())?;
    Ok(())
}

fn scram_attribute<'a>(message: &'a str, key: &str) -> Option<&'a str> {
    message.split(',').find_map(|part| {
        part.strip_prefix(key)
            .and_then(|rest| rest.strip_prefix('='))
    })
}

fn auth_code(code: u32) -> Vec<u8> {
    code.to_be_bytes().to_vec()
}

fn read_startup_body(wire: &mut Wire) -> Result<Vec<u8>, SpydError> {
    let mut length = [0u8; 4];
    wire.read_exact(&mut length).map_err(SpydError::Io)?;
    let length = u32::from_be_bytes(length) as usize;
    if !(8..=MAX_STARTUP_BYTES).contains(&length) {
        return Err(SpydError::InvalidArgument(
            "invalid PostgreSQL startup packet length".to_owned(),
        ));
    }
    let mut body = vec![0u8; length - 4];
    wire.read_exact(&mut body).map_err(SpydError::Io)?;
    Ok(body)
}

fn split_u32(body: &[u8]) -> Result<(u32, Vec<u8>), SpydError> {
    if body.len() < 4 {
        return Err(SpydError::InvalidArgument(
            "PostgreSQL startup packet is truncated".to_owned(),
        ));
    }
    Ok((
        u32::from_be_bytes(body[..4].try_into().expect("four bytes")),
        body[4..].to_vec(),
    ))
}

fn cancel_request(context: &PgContext, payload: &[u8]) {
    let Ok(key) = <[u8; 8]>::try_from(payload) else {
        return;
    };
    let pid = u32::from_be_bytes(key[..4].try_into().expect("four bytes"));
    let secret = u32::from_be_bytes(key[4..].try_into().expect("four bytes"));
    if let Some(token) = context.cancellations.lock().get(&(pid, secret)) {
        token.cancel();
    }
}

fn parse_startup_parameters(payload: &[u8]) -> Result<HashMap<String, String>, SpydError> {
    let mut parameters = HashMap::new();
    let mut parts = payload.split(|byte| *byte == 0);
    while let Some(key) = parts.next() {
        if key.is_empty() {
            break;
        }
        let value = parts.next().ok_or_else(|| {
            SpydError::InvalidArgument("startup parameter has no value".to_owned())
        })?;
        parameters.insert(
            String::from_utf8(key.to_vec())
                .map_err(|_| SpydError::InvalidArgument("startup key is not UTF-8".to_owned()))?,
            String::from_utf8(value.to_vec())
                .map_err(|_| SpydError::InvalidArgument("startup value is not UTF-8".to_owned()))?,
        );
    }
    Ok(parameters)
}

fn send_message(wire: &mut Wire, kind: u8, body: &[u8]) -> io::Result<()> {
    wire.write_all(&[kind])?;
    wire.write_all(&((body.len() + 4) as u32).to_be_bytes())?;
    wire.write_all(body)?;
    wire.flush()
}

fn row_description(
    wire: &mut Wire,
    columns: &[SqlColumn],
    formats: &[i16],
) -> Result<(), SqlError> {
    let mut body = Vec::new();
    body.extend_from_slice(&(columns.len() as u16).to_be_bytes());
    for (index, column) in columns.iter().enumerate() {
        body.extend_from_slice(column.name.as_bytes());
        body.push(0);
        body.extend_from_slice(&0u32.to_be_bytes());
        body.extend_from_slice(&0i16.to_be_bytes());
        body.extend_from_slice(&column_type_oid(column).to_be_bytes());
        body.extend_from_slice(&type_size(&column.data_type).to_be_bytes());
        body.extend_from_slice(&(-1i32).to_be_bytes());
        body.extend_from_slice(&formats[index].to_be_bytes());
    }
    send_message(wire, b'T', &body).map_err(|error| SqlError::new("08006", error.to_string()))
}

fn data_row(
    wire: &mut Wire,
    row: &[Value],
    columns: &[SqlColumn],
    formats: &[i16],
) -> Result<(), SqlError> {
    let mut body = Vec::new();
    body.extend_from_slice(&(row.len() as u16).to_be_bytes());
    for (index, value) in row.iter().enumerate() {
        if matches!(value, Value::Null) {
            body.extend_from_slice(&(-1i32).to_be_bytes());
            continue;
        }
        let encoded = if formats[index] == 1 {
            encode_binary(value, &columns[index].data_type)?
        } else {
            encode_text(value, &columns[index].data_type).into_bytes()
        };
        body.extend_from_slice(&(encoded.len() as i32).to_be_bytes());
        body.extend_from_slice(&encoded);
    }
    send_message(wire, b'D', &body).map_err(|error| SqlError::new("08006", error.to_string()))
}

fn send_parameter_status(wire: &mut Wire, name: &str, value: &str) -> io::Result<()> {
    let mut body = Vec::with_capacity(name.len() + value.len() + 2);
    body.extend_from_slice(name.as_bytes());
    body.push(0);
    body.extend_from_slice(value.as_bytes());
    body.push(0);
    send_message(wire, b'S', &body)
}

fn send_error_raw(wire: &mut Wire, code: &str, message: &str) -> io::Result<()> {
    let mut body = Vec::new();
    body.push(b'S');
    body.extend_from_slice(b"ERROR\0");
    body.push(b'C');
    body.extend_from_slice(code.as_bytes());
    body.push(0);
    body.push(b'M');
    body.extend_from_slice(message.as_bytes());
    body.push(0);
    body.push(0);
    send_message(wire, b'E', &body)
}

impl Wire {
    fn set_read_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        match self {
            Wire::Plain(stream) => stream.set_read_timeout(timeout),
            Wire::Tls(stream) => stream.sock.set_read_timeout(timeout),
        }
    }
}

enum WireRead {
    Message(u8, Vec<u8>),
    Idle,
    Closed,
}

fn read_message_when_idle(
    wire: &mut Wire,
    idle: Duration,
    active: Duration,
) -> io::Result<WireRead> {
    wire.set_read_timeout(Some(idle))?;
    let mut header = [0u8; 5];
    match wire.read_exact(&mut header[..1]) {
        Ok(()) => {}
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
            ) =>
        {
            return Ok(WireRead::Idle);
        }
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => {
            return Ok(WireRead::Closed);
        }
        Err(error) => return Err(error),
    }
    wire.set_read_timeout(Some(active))?;
    if wire.read_exact(&mut header[1..]).is_err() {
        return Ok(WireRead::Closed);
    }
    let kind = header[0];
    let length = u32::from_be_bytes(header[1..].try_into().expect("four bytes")) as usize;
    if !(4..=MAX_MESSAGE_BYTES).contains(&length) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid PostgreSQL message length",
        ));
    }
    let mut body = vec![0u8; length - 4];
    wire.read_exact(&mut body)?;
    Ok(WireRead::Message(kind, body))
}

fn read_message(wire: &mut Wire) -> io::Result<Option<(u8, Vec<u8>)>> {
    let mut header = [0u8; 5];
    if wire.read_exact(&mut header).is_err() {
        return Ok(None);
    }
    let kind = header[0];
    let length = u32::from_be_bytes(header[1..].try_into().expect("four bytes")) as usize;
    if !(4..=MAX_MESSAGE_BYTES).contains(&length) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid PostgreSQL message length",
        ));
    }
    let mut body = vec![0u8; length - 4];
    wire.read_exact(&mut body)?;
    Ok(Some((kind, body)))
}

enum NotificationCommand {
    Listen(String),
    Unlisten(Option<String>),
    Notify(String, String),
}

fn validate_notification_channel(channel: &str) -> Result<(), SqlError> {
    if channel.contains('\0') {
        return Err(SqlError::new(
            "22023",
            "notification channel must not contain NUL bytes",
        ));
    }
    if channel.len() > MAX_NOTIFICATION_CHANNEL_BYTES {
        return Err(SqlError::new(
            "42602",
            format!("notification channel name exceeds {MAX_NOTIFICATION_CHANNEL_BYTES} bytes"),
        ));
    }
    Ok(())
}

fn notification_command(sql: &str) -> Option<Result<NotificationCommand, SqlError>> {
    let text = sql.trim().trim_end_matches(';').trim();
    let (keyword, rest) = text.split_once(char::is_whitespace)?;
    let command = match keyword.to_ascii_uppercase().as_str() {
        "LISTEN" => {
            let channel = notification_name(rest);
            if channel.is_empty() {
                return Some(Err(SqlError::new("42601", "LISTEN needs a channel")));
            }
            if let Err(error) = validate_notification_channel(&channel) {
                return Some(Err(error));
            }
            NotificationCommand::Listen(channel)
        }
        "UNLISTEN" => {
            let channel = rest.trim();
            if channel == "*" {
                NotificationCommand::Unlisten(None)
            } else {
                let channel = notification_name(channel);
                if channel.is_empty() {
                    return Some(Err(SqlError::new(
                        "42601",
                        "UNLISTEN needs a channel or `*`",
                    )));
                }
                if let Err(error) = validate_notification_channel(&channel) {
                    return Some(Err(error));
                }
                NotificationCommand::Unlisten(Some(channel))
            }
        }
        "NOTIFY" => {
            let (channel, payload) = rest.split_once(',').unwrap_or((rest, ""));
            let channel = notification_name(channel);
            if channel.is_empty() {
                return Some(Err(SqlError::new("42601", "NOTIFY needs a channel")));
            }
            if let Err(error) = validate_notification_channel(&channel) {
                return Some(Err(error));
            }
            let payload = payload.trim();
            let payload =
                if payload.starts_with('\'') && payload.ends_with('\'') && payload.len() >= 2 {
                    payload[1..payload.len() - 1].replace("''", "'")
                } else {
                    payload.to_owned()
                };
            if payload.contains('\0') {
                return Some(Err(SqlError::new(
                    "22023",
                    "notification payload must not contain NUL bytes",
                )));
            }
            if payload.len() > MAX_NOTIFICATION_PAYLOAD_BYTES {
                return Some(Err(SqlError::new(
                    "22023",
                    format!("notification payload exceeds {MAX_NOTIFICATION_PAYLOAD_BYTES} bytes"),
                )));
            }
            NotificationCommand::Notify(channel, payload)
        }
        _ => return None,
    };
    Some(Ok(command))
}

fn notification_name(value: &str) -> String {
    let value = value.trim();
    value
        .strip_prefix('"')
        .and_then(|value| value.strip_suffix('"'))
        .or_else(|| {
            value
                .strip_prefix('`')
                .and_then(|value| value.strip_suffix('`'))
        })
        .unwrap_or(value)
        .to_owned()
}

fn check_replication_session(database: &Database, previous: &mut Option<u64>) -> SpydResult<()> {
    if !database.engine().replication_required() {
        return Ok(());
    }
    let epoch = database.replication_session_epoch()?;
    if previous.is_some_and(|old| old != epoch) {
        return Err(SpydError::Replication { message: "database leadership/session epoch changed; reconnect before using cached portals or cursors".to_owned(), outcome_unknown: false });
    }
    *previous = Some(epoch);
    Ok(())
}

impl Connection {
    fn register_cancellation(&self, token: &CancellationToken) -> ActiveCancellation {
        let key = (self.backend_pid, self.backend_secret);
        self.cancellations.lock().insert(key, token.clone());
        ActiveCancellation {
            cancellations: Arc::clone(&self.cancellations),
            key,
        }
    }

    fn handle(&mut self, (kind, body): (u8, Vec<u8>)) -> io::Result<()> {
        if kind != b'X'
            && let Err(error) = check_replication_session(&self.database, &mut self.replica_epoch)
        {
            self.closed = true;
            return self.send_error("57P03", &error.to_string());
        }
        self.drain_notifications()?;
        if self.copy_in.is_some() {
            return self.handle_copy_message(kind, body);
        }
        match kind {
            b'Q' => self.simple_query(&body),
            b'P' => self.parse(&body),
            b'B' => self.bind(&body),
            b'D' => self.describe(&body),
            b'E' => self.execute(&body),
            b'S' => {
                send_message(&mut self.wire, b'Z', &[self.transaction])?;
                Ok(())
            }
            b'C' => self.close_portal_or_statement(&body),
            b'H' => Ok(()),
            b'X' => {
                self.closed = true;
                Ok(())
            }
            b'F' => self.send_error("0A000", "function calls are not supported"),
            _ => self.send_error("08P01", "unknown PostgreSQL message type"),
        }
    }

    fn send_error(&mut self, code: &str, message: &str) -> io::Result<()> {
        send_error_raw(&mut self.wire, code, message)
    }

    fn execute_spyd(
        &self,
        source: &str,
        parameters: &[Value],
    ) -> Result<spyd_query::QueryResult, SqlError> {
        let quotas = self.configuration.read().workload_quotas.clone();
        let _workload_query_guard = match workload_of(&self.session) {
            Some(workload) => match acquire_workload_query(&self.workload_usage, workload, &quotas)
            {
                Ok(guard) => guard,
                Err(()) => {
                    return Err(SqlError::new(
                        "53300",
                        "the workload active-query quota is exhausted",
                    ));
                }
            },
            None => None,
        };
        let trace_started = crate::otlp::now_unix_nanos();
        let token = CancellationToken::new();
        let _active = self.register_cancellation(&token);
        // The pool bounds how many statements run at once, so a statement
        // that arrives when every worker is busy waits here rather than
        // asking the engine for another concurrent execution. A cancellation
        // reaches a waiter, and so does the queue timeout: both leave the
        // queue rather than being admitted long after they were asked for.
        let slot = match self.pool.acquire(false, &token) {
            Ok(slot) => slot,
            Err(refused) => {
                return Err(SqlError::new(
                    "53300",
                    refused.message(self.pool.waiting(), self.pool.config().queue_timeout),
                ));
            }
        };
        let result = if let Some(transaction) = &self.transaction_handle {
            transaction
                .execute(&self.session, source, parameters, Some(&token))
                .map_err(transaction_error)
        } else {
            self.database
                .execute_with_as_cancellable(&self.session, source, parameters, &token)
                .map_err(engine_error)
        };
        drop(slot);
        if let Some(otlp) = self.otlp.as_ref() {
            otlp.record_span(
                "pgwire.query",
                vec![
                    ("user".to_owned(), self.session.user().to_owned()),
                    (
                        "tenant".to_owned(),
                        self.session
                            .tenant()
                            .map(|tenant| tenant.to_string())
                            .unwrap_or_default(),
                    ),
                ],
                trace_started,
                crate::otlp::now_unix_nanos(),
                result.is_err(),
            );
        }
        result
    }

    fn stream_spyd(
        &mut self,
        source: &str,
        parameters: &[Value],
    ) -> Result<Option<spyd_query::QueryResult>, SqlError> {
        let quotas = self.configuration.read().workload_quotas.clone();
        let _workload_query_guard = match workload_of(&self.session) {
            Some(workload) => match acquire_workload_query(&self.workload_usage, workload, &quotas)
            {
                Ok(guard) => guard,
                Err(()) => {
                    return Err(SqlError::new(
                        "53300",
                        "the workload active-query quota is exhausted",
                    ));
                }
            },
            None => None,
        };
        let database = Arc::clone(&self.database);
        let session = self.session.clone();
        let prepared = database
            .prepare_as(&session, source)
            .map_err(engine_error)?;
        if !prepared.is_query() {
            return Ok(None);
        }
        let started = crate::otlp::now_unix_nanos();
        let token = CancellationToken::new();
        let _active = self.register_cancellation(&token);
        let mut sink = StreamSink {
            wire: &mut self.wire,
            columns: Vec::new(),
            formats: Vec::new(),
            send_description: true,
        };
        let result = database.execute_prepared_query_stream_as(
            &session,
            &prepared,
            parameters,
            &HashMap::new(),
            Some(&token),
            &mut sink,
        );
        if let Some(otlp) = self.otlp.as_ref() {
            otlp.record_span(
                "pgwire.query",
                vec![
                    ("user".to_owned(), session.user().to_owned()),
                    (
                        "tenant".to_owned(),
                        session
                            .tenant()
                            .map(|tenant| tenant.to_string())
                            .unwrap_or_default(),
                    ),
                ],
                started,
                crate::otlp::now_unix_nanos(),
                result.is_err(),
            );
        }
        result.map_err(engine_error).map(Some)
    }

    fn execute_transaction_stream(
        &mut self,
        source: &str,
        parameters: &[Value],
        formats: Vec<i16>,
        send_description: bool,
    ) -> Result<TxExecutionOutcome, SqlError> {
        let (events, responses) = mpsc::sync_channel(16);
        let token = CancellationToken::new();
        let _active = self.register_cancellation(&token);
        self.transaction_handle
            .as_ref()
            .ok_or_else(|| SqlError::new("25000", "there is no transaction"))?
            .execute_stream(&self.session, source, parameters, Some(&token), events)
            .map_err(transaction_error)?;
        let mut columns = Vec::new();
        let mut formats = formats;
        loop {
            let event = responses.recv().map_err(|_| {
                SqlError::new("08006", "the transaction thread stopped during a query")
            })?;
            match event {
                TxStreamEvent::Columns(result_columns) => {
                    columns = result_columns
                        .into_iter()
                        .map(|column| SqlColumn {
                            name: column.name,
                            data_type: column.data_type,
                        })
                        .collect();
                    formats = resolve_formats(&formats, columns.len());
                    if send_description {
                        row_description(&mut self.wire, &columns, &formats)?;
                    }
                }
                TxStreamEvent::Row(row) => {
                    data_row(&mut self.wire, &row, &columns, &formats)?;
                }
                TxStreamEvent::Streamed(result) => {
                    return Ok(TxExecutionOutcome::Streamed(result));
                }
                TxStreamEvent::Materialized(result) => {
                    return Ok(TxExecutionOutcome::Materialized(result));
                }
                TxStreamEvent::Error(message) => {
                    return Err(transaction_error(message));
                }
            }
        }
    }

    fn stream_prepared_query(
        &mut self,
        prepared: &PreparedStatement,
        parameters: &[Value],
        formats: Vec<i16>,
        send_description: bool,
    ) -> Result<spyd_query::QueryResult, SqlError> {
        let database = Arc::clone(&self.database);
        let session = self.session.clone();
        let started = crate::otlp::now_unix_nanos();
        let token = CancellationToken::new();
        let _active = self.register_cancellation(&token);
        let mut sink = StreamSink {
            wire: &mut self.wire,
            columns: Vec::new(),
            formats,
            send_description,
        };
        let result = database.execute_prepared_query_stream_as(
            &session,
            prepared,
            parameters,
            &HashMap::new(),
            Some(&token),
            &mut sink,
        );
        if let Some(otlp) = self.otlp.as_ref() {
            otlp.record_span(
                "pgwire.query",
                vec![
                    ("user".to_owned(), session.user().to_owned()),
                    (
                        "tenant".to_owned(),
                        session
                            .tenant()
                            .map(|tenant| tenant.to_string())
                            .unwrap_or_default(),
                    ),
                ],
                started,
                crate::otlp::now_unix_nanos(),
                result.is_err(),
            );
        }
        result.map_err(engine_error)
    }

    fn notification_key(&self, channel: String) -> NotificationKey {
        NotificationKey {
            database: self.session.database_name().to_owned(),
            tenant: self.session.tenant(),
            channel,
        }
    }

    fn drain_notifications(&mut self) -> io::Result<()> {
        let mut catalog = None;
        while let Ok(notification) = self.notification_receiver.try_recv() {
            let cat = catalog.get_or_insert_with(|| self.database.catalog());
            if spyd_query::security::authorize_listen(cat, &self.session, &notification.channel)
                .is_err()
            {
                self.listened.remove(&notification.channel);
                self.notifications.unsubscribe(
                    self.backend_pid,
                    self.session.database_name(),
                    self.session.tenant(),
                    Some(&notification.channel),
                );
                continue;
            }
            let mut body =
                Vec::with_capacity(4 + notification.channel.len() + notification.payload.len() + 2);
            body.extend_from_slice(&self.backend_pid.to_be_bytes());
            body.extend_from_slice(notification.channel.as_bytes());
            body.push(0);
            body.extend_from_slice(notification.payload.as_bytes());
            body.push(0);
            send_message(&mut self.wire, b'A', &body)?;
        }
        Ok(())
    }

    fn run_notification_command(&mut self, command: NotificationCommand) -> Result<(), SqlError> {
        match command {
            NotificationCommand::Listen(channel) => {
                let catalog = self.database.catalog();
                spyd_query::security::authorize_listen(&catalog, &self.session, &channel)
                    .map_err(engine_error)?;
                if !self.listened.contains(&channel)
                    && self.listened.len() >= MAX_LISTENS_PER_CONNECTION
                {
                    return Err(SqlError::new(
                        "54000",
                        format!(
                            "cannot listen on more than {MAX_LISTENS_PER_CONNECTION} channels per connection"
                        ),
                    ));
                }
                if self.listened.insert(channel.clone()) {
                    let key = self.notification_key(channel);
                    self.notifications.subscribe(
                        self.backend_pid,
                        key,
                        self.notification_sender.clone(),
                    );
                }
                self.command_complete("LISTEN")
            }
            NotificationCommand::Unlisten(channel) => {
                match channel {
                    Some(channel) => {
                        self.listened.remove(&channel);
                        self.notifications.unsubscribe(
                            self.backend_pid,
                            self.session.database_name(),
                            self.session.tenant(),
                            Some(&channel),
                        );
                    }
                    None => {
                        self.listened.clear();
                        self.notifications.unsubscribe(
                            self.backend_pid,
                            self.session.database_name(),
                            self.session.tenant(),
                            None,
                        );
                    }
                }
                self.command_complete("UNLISTEN")
            }
            NotificationCommand::Notify(channel, payload) => {
                let catalog = self.database.catalog();
                spyd_query::security::authorize_notify(&catalog, &self.session, &channel)
                    .map_err(engine_error)?;
                if self.transaction_handle.is_some() {
                    if self.pending_notifications.len() >= MAX_PENDING_NOTIFICATIONS {
                        return Err(SqlError::new(
                            "54000",
                            format!(
                                "cannot queue more than {MAX_PENDING_NOTIFICATIONS} notifications per transaction"
                            ),
                        ));
                    }
                    self.pending_notifications.push((channel, payload));
                } else {
                    let key = self.notification_key(channel);
                    self.notifications.notify(&key, &payload);
                }
                self.command_complete("NOTIFY")
            }
        }
    }

    fn flush_pending_notifications(&mut self) {
        let catalog = self.database.catalog();
        let database = self.session.database_name().to_owned();
        let tenant = self.session.tenant();
        for (channel, payload) in self.pending_notifications.drain(..) {
            if spyd_query::security::authorize_notify(&catalog, &self.session, &channel).is_ok() {
                let key = NotificationKey {
                    database: database.clone(),
                    tenant,
                    channel,
                };
                self.notifications.notify(&key, &payload);
            }
        }
    }

    fn simple_query(&mut self, body: &[u8]) -> io::Result<()> {
        let sql = c_string(body, 0).unwrap_or_default();
        if let Some(command) = notification_command(&sql) {
            match command {
                Ok(command) => {
                    if let Err(error) = self.run_notification_command(command) {
                        self.send_error(error.code, &error.message)?;
                        return send_message(&mut self.wire, b'Z', &[self.transaction]);
                    }
                    return send_message(&mut self.wire, b'Z', &[self.transaction]);
                }
                Err(error) => {
                    self.send_error(error.code, &error.message)?;
                    return send_message(&mut self.wire, b'Z', &[self.transaction]);
                }
            }
        }
        let translated = match sql::translate(&self.database, &self.session, &sql) {
            Ok(commands) => commands,
            Err(error) => {
                self.send_error(error.code, &error.message)?;
                return send_message(&mut self.wire, b'Z', &[self.transaction]);
            }
        };
        for command in translated {
            if let Err(error) = self.run_command(command, &[]) {
                self.send_error(error.code, &error.message)?;
                return send_message(&mut self.wire, b'Z', &[self.transaction]);
            }
            if self.copy_in.is_some() {
                return Ok(());
            }
        }
        send_message(&mut self.wire, b'Z', &[self.transaction])
    }

    fn run_command(&mut self, command: Command, parameters: &[Value]) -> Result<(), SqlError> {
        match command {
            Command::Spyd(source) => {
                if self.transaction_handle.is_some() {
                    return match self.execute_transaction_stream(
                        &source,
                        parameters,
                        Vec::new(),
                        true,
                    )? {
                        TxExecutionOutcome::Streamed(result) => {
                            self.command_complete(&format!("SELECT {}", result.affected))
                        }
                        TxExecutionOutcome::Materialized(result) => {
                            let tag = command_tag(&source, &result);
                            self.write_result(&result, &[], true, Some(&tag))
                        }
                    };
                }
                if let Some(result) = self.stream_spyd(&source, parameters)? {
                    return self.command_complete(&format!("SELECT {}", result.affected));
                }
                let result = self.execute_spyd(&source, parameters)?;
                let tag = command_tag(&source, &result);
                self.write_result(&result, &[], true, Some(&tag))
            }
            Command::Catalog(sql) => {
                let command = sql::catalog_rows(&self.database, &self.session, &sql, &[])?;
                match command {
                    Command::Rows { columns, rows, tag } => {
                        self.write_rows(&columns, &rows, &tag, &[], true)
                    }
                    _ => self.command_complete("SELECT 0"),
                }
            }
            Command::Rows { columns, rows, tag } => {
                self.write_rows(&columns, &rows, &tag, &[], true)
            }
            Command::CopyOut {
                table,
                columns,
                format,
                header,
            } => self.copy_out(&table, &columns, format, header),
            Command::CopyOutFile {
                table,
                columns,
                path,
                format,
                header,
            } => self.copy_out_file(&table, &columns, &path, format, header),
            Command::CopyOutQuery {
                source,
                format,
                header,
            } => self.copy_out_query(&source, format, header),
            Command::CopyIn {
                table,
                columns,
                format,
                header,
            } => self.copy_in(table, columns, format, header),
            Command::CopyInFile {
                table,
                columns,
                path,
                format,
                header,
            } => self.copy_in_file(table, columns, &path, format, header),
            Command::DeclareCursor { name, source } => self.declare_cursor(name, source),
            Command::FetchCursor { name, count } => self.fetch_cursor(&name, count),
            Command::CloseCursor { name } => self.close_cursor(name.as_deref()),
            Command::Begin { isolation } => self.control(Control::Begin(isolation)),
            Command::Commit => self.control(Control::Commit),
            Command::Rollback => self.control(Control::Rollback),
            Command::Savepoint(name) => self.control(Control::Savepoint(name)),
            Command::RollbackToSavepoint(name) => self.control(Control::RollbackToSavepoint(name)),
            Command::ReleaseSavepoint(name) => self.control(Control::ReleaseSavepoint(name)),
            Command::Set => self.command_complete("SET"),
            Command::SetSearchPath(path) => self.control(Control::SetSearchPath(path)),
            Command::SetTransaction { isolation, session } => {
                self.control(Control::SetTransaction { isolation, session })
            }
            Command::CreateDatabase {
                name,
                if_not_exists,
            } => self.control(Control::CreateDatabase {
                name,
                if_not_exists,
            }),
            Command::DropDatabase { name, if_exists } => {
                self.control(Control::DropDatabase { name, if_exists })
            }
            Command::Empty(tag) => self.command_complete(tag),
        }
    }

    fn declare_cursor(&mut self, name: String, source: String) -> Result<(), SqlError> {
        if self.transaction_handle.is_none() {
            return Err(SqlError::new(
                "25P01",
                "DECLARE CURSOR can only be used in a transaction block",
            ));
        }
        if self.cursors.contains_key(&name) {
            return Err(SqlError::new(
                "42P03",
                format!("cursor `{name}` already exists"),
            ));
        }
        let result = self.execute_spyd(&source, &[])?;
        let columns = result
            .columns
            .iter()
            .map(|column| SqlColumn {
                name: column.name.clone(),
                data_type: column.data_type.clone(),
            })
            .collect();
        self.cursors.insert(
            name,
            CursorRows {
                columns,
                rows: result.rows,
                position: 0,
            },
        );
        self.command_complete("DECLARE CURSOR")
    }

    fn fetch_cursor(&mut self, name: &str, count: usize) -> Result<(), SqlError> {
        let Some(cursor) = self.cursors.get_mut(name) else {
            return Err(SqlError::new(
                "34000",
                format!("cursor `{name}` does not exist"),
            ));
        };
        let take = count.min(cursor.rows.len().saturating_sub(cursor.position));
        let rows = cursor.rows[cursor.position..cursor.position + take].to_vec();
        cursor.position += take;
        let columns = cursor.columns.clone();
        let tag = format!("FETCH {}", rows.len());
        self.write_rows(&columns, &rows, &tag, &[], true)
    }

    fn close_cursor(&mut self, name: Option<&str>) -> Result<(), SqlError> {
        match name {
            Some(name) => {
                if self.cursors.remove(name).is_none() {
                    return Err(SqlError::new(
                        "34000",
                        format!("cursor `{name}` does not exist"),
                    ));
                }
            }
            None => self.cursors.clear(),
        }
        self.command_complete("CLOSE CURSOR")
    }

    fn copy_out(
        &mut self,
        table: &str,
        columns: &[sql::CopyColumn],
        format: sql::CopyFormat,
        header: bool,
    ) -> Result<(), SqlError> {
        let projection = columns
            .iter()
            .map(|column| copy_identifier(&column.name))
            .collect::<Vec<_>>()
            .join(", ");
        let source = format!("{table} | pick {projection}");
        let result = self.execute_spyd(&source, &[])?;
        self.write_copy_out(&result, columns, format, header)
    }

    fn copy_out_query(
        &mut self,
        source: &str,
        format: sql::CopyFormat,
        header: bool,
    ) -> Result<(), SqlError> {
        let result = self.execute_spyd(source, &[])?;
        let columns = result
            .columns
            .iter()
            .map(|column| sql::CopyColumn {
                name: column.name.clone(),
                data_type: column.data_type.clone(),
            })
            .collect::<Vec<_>>();
        self.write_copy_out(&result, &columns, format, header)
    }

    fn copy_out_file(
        &mut self,
        table: &str,
        columns: &[sql::CopyColumn],
        path: &str,
        format: sql::CopyFormat,
        header: bool,
    ) -> Result<(), SqlError> {
        let path = self.copy_path(path, true)?;
        let projection = columns
            .iter()
            .map(|column| copy_identifier(&column.name))
            .collect::<Vec<_>>()
            .join(", ");
        let source = format!("{table} | pick {projection}");
        let result = self.execute_spyd(&source, &[])?;
        let data = copy_bytes(&result, columns, format, header)?;
        if data.len() > MAX_COPY_BYTES {
            return Err(SqlError::new("54000", "the COPY output is too large"));
        }
        write_copy_file(&path, &data)?;
        self.command_complete(&format!("COPY {}", result.rows.len()))
    }

    fn copy_in_file(
        &mut self,
        table: String,
        columns: Vec<sql::CopyColumn>,
        path: &str,
        format: sql::CopyFormat,
        header: bool,
    ) -> Result<(), SqlError> {
        let path = self.copy_path(path, false)?;
        let metadata = fs::metadata(&path).map_err(|error| {
            SqlError::new(
                "58030",
                format!("the COPY input file cannot be read: {error}"),
            )
        })?;
        if metadata.len() > MAX_COPY_BYTES as u64 {
            return Err(SqlError::new("54000", "the COPY input is too large"));
        }
        let data = fs::read(&path).map_err(|error| {
            SqlError::new(
                "58030",
                format!("the COPY input file cannot be read: {error}"),
            )
        })?;
        if data.len() > MAX_COPY_BYTES {
            return Err(SqlError::new("54000", "the COPY input is too large"));
        }
        let count = self.finish_copy_in(CopyIn {
            table,
            columns,
            format,
            header,
            data,
        })?;
        self.command_complete(&format!("COPY {count}"))
    }

    /// A typed value as the JSON a bound parameter carries.
    ///
    /// `serde_json::Number` holds a `u64` in full, so an unsigned integer above
    /// `i64::MAX` is written as the number it is; a JSON *text* of the digits
    /// would reach the engine as a text and be refused by a `u64` column, which
    /// is a different value rather than a lossy one.
    fn json_of(value: &Value) -> serde_json::Value {
        match value {
            Value::Null => serde_json::Value::Null,
            Value::Bool(flag) => serde_json::Value::Bool(*flag),
            Value::I8(number) => (*number).into(),
            Value::I16(number) => (*number).into(),
            Value::I32(number) => (*number).into(),
            Value::I64(number) => (*number).into(),
            Value::U8(number) => (*number).into(),
            Value::U16(number) => (*number).into(),
            Value::U32(number) => (*number).into(),
            Value::U64(number) => serde_json::Value::Number((*number).into()),
            Value::F32(number) => serde_json::Number::from_f64(f64::from(*number))
                .map(serde_json::Value::Number)
                .unwrap_or(serde_json::Value::Null),
            Value::F64(number) => serde_json::Number::from_f64(*number)
                .map(serde_json::Value::Number)
                .unwrap_or(serde_json::Value::Null),
            Value::Text(text) | Value::String(text) => serde_json::Value::String(text.to_string()),
            Value::Bytes(bytes) => serde_json::Value::String(
                bytes
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect::<String>(),
            ),
            Value::Timestamp(micros) => serde_json::json!({ "$timestamp": micros }),
            Value::Date(days) => serde_json::json!({ "$date": days }),
            Value::Json(json) => json.clone(),
            Value::Decimal { mantissa, scale } => serde_json::json!({
                "mantissa": mantissa.to_string(),
                "scale": scale,
            }),
            Value::Array(items) => {
                serde_json::Value::Array(items.iter().map(Self::json_of).collect())
            }
            other => serde_json::Value::String(other.to_string()),
        }
    }

    /// Resolve a COPY path inside the configured directory.
    ///
    /// Only ordinary relative components are accepted. The parent is
    /// canonicalized so a symlink cannot leave the directory, and an existing
    /// symlink at the target is refused for both reads and writes.
    fn copy_path(&self, path: &str, writing: bool) -> Result<PathBuf, SqlError> {
        let directory = self
            .configuration
            .read()
            .copy_directory
            .clone()
            .ok_or_else(|| {
                SqlError::new(
                    "0A000",
                    "COPY file targets need a configured copy_directory",
                )
            })?;
        let base = fs::canonicalize(&directory).map_err(|error| {
            SqlError::new(
                "58030",
                format!("the COPY directory cannot be read: {error}"),
            )
        })?;
        if !base.is_dir() {
            return Err(SqlError::new(
                "58030",
                "the configured COPY directory is not a directory",
            ));
        }
        let relative = Path::new(path);
        if relative.as_os_str().is_empty() || relative.is_absolute() {
            return Err(SqlError::new(
                "22023",
                "a COPY path must be relative to the configured directory",
            ));
        }
        for component in relative.components() {
            match component {
                Component::Normal(_) => {}
                Component::CurDir
                | Component::ParentDir
                | Component::RootDir
                | Component::Prefix(_) => {
                    return Err(SqlError::new(
                        "22023",
                        "a COPY path may not contain `.`, `..`, or a root",
                    ));
                }
            }
        }
        let parent = relative
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let parent = fs::canonicalize(base.join(parent)).map_err(|error| {
            SqlError::new(
                "58030",
                format!("the COPY directory cannot be read: {error}"),
            )
        })?;
        if !parent.starts_with(&base) {
            return Err(SqlError::new(
                "22023",
                "the COPY path leaves the configured directory",
            ));
        }
        let name = relative
            .file_name()
            .ok_or_else(|| SqlError::new("22023", "a COPY path must name a file"))?;
        let target = parent.join(name);
        if let Ok(metadata) = fs::symlink_metadata(&target) {
            if metadata.file_type().is_symlink() {
                return Err(SqlError::new(
                    "22023",
                    "the COPY path may not be a symbolic link",
                ));
            }
            if writing && metadata.is_dir() {
                return Err(SqlError::new("22023", "the COPY target is a directory"));
            }
        }
        if !writing {
            let resolved = fs::canonicalize(&target).map_err(|error| {
                SqlError::new(
                    "58030",
                    format!("the COPY input file cannot be read: {error}"),
                )
            })?;
            if !resolved.starts_with(&base) {
                return Err(SqlError::new(
                    "22023",
                    "the COPY path leaves the configured directory",
                ));
            }
        }
        Ok(target)
    }

    fn write_copy_out(
        &mut self,
        result: &spyd_query::QueryResult,
        columns: &[sql::CopyColumn],
        format: sql::CopyFormat,
        header: bool,
    ) -> Result<(), SqlError> {
        let body = copy_response_body(columns.len());
        send_message(&mut self.wire, b'H', &body)
            .map_err(|error| SqlError::new("08006", error.to_string()))?;
        let data = copy_bytes(result, columns, format, header)?;
        for chunk in data.chunks(64 * 1024) {
            send_message(&mut self.wire, b'd', chunk)
                .map_err(|error| SqlError::new("08006", error.to_string()))?;
        }
        send_message(&mut self.wire, b'c', &[])
            .map_err(|error| SqlError::new("08006", error.to_string()))?;
        self.command_complete(&format!("COPY {}", result.rows.len()))
    }

    fn copy_in(
        &mut self,
        table: String,
        columns: Vec<sql::CopyColumn>,
        format: sql::CopyFormat,
        header: bool,
    ) -> Result<(), SqlError> {
        if self.copy_in.is_some() {
            return Err(SqlError::new("25001", "COPY is already in progress"));
        }
        let body = copy_response_body(columns.len());
        send_message(&mut self.wire, b'G', &body)
            .map_err(|error| SqlError::new("08006", error.to_string()))?;
        self.copy_in = Some(CopyIn {
            table,
            columns,
            format,
            header,
            data: Vec::new(),
        });
        Ok(())
    }

    fn handle_copy_message(&mut self, kind: u8, body: Vec<u8>) -> io::Result<()> {
        match kind {
            b'd' => {
                let Some(copy) = self.copy_in.as_mut() else {
                    return self.send_error("08P01", "COPY is not in progress");
                };
                if copy.data.len().saturating_add(body.len()) > MAX_COPY_BYTES {
                    self.copy_in = None;
                    self.send_error("54000", "the COPY input is too large")?;
                    return send_message(&mut self.wire, b'Z', &[self.transaction]);
                }
                copy.data.extend_from_slice(&body);
                Ok(())
            }
            b'c' => {
                let Some(copy) = self.copy_in.take() else {
                    return self.send_error("08P01", "COPY is not in progress");
                };
                match self.finish_copy_in(copy) {
                    Ok(count) => {
                        self.command_complete(&format!("COPY {count}"))
                            .map_err(io_error)?;
                        send_message(&mut self.wire, b'Z', &[self.transaction])
                    }
                    Err(error) => {
                        self.send_error(error.code, &error.message)?;
                        send_message(&mut self.wire, b'Z', &[self.transaction])
                    }
                }
            }
            b'f' => {
                self.copy_in = None;
                self.send_error("57014", "COPY was cancelled by the client")?;
                send_message(&mut self.wire, b'Z', &[self.transaction])
            }
            _ => {
                self.copy_in = None;
                self.send_error(
                    "08P01",
                    "a COPY-in stream accepts CopyData, CopyDone, or CopyFail",
                )?;
                send_message(&mut self.wire, b'Z', &[self.transaction])
            }
        }
    }

    fn finish_copy_in(&self, copy: CopyIn) -> Result<u64, SqlError> {
        match copy.format {
            sql::CopyFormat::Csv => {
                let mut rows = parse_csv(&copy.data)?;
                if copy.header && !rows.is_empty() {
                    rows.remove(0);
                }
                if rows.is_empty() {
                    return Ok(0);
                }
                let mut objects = Vec::with_capacity(rows.len());
                for row in rows {
                    if row.len() != copy.columns.len() {
                        return Err(SqlError::new(
                            "22P04",
                            format!(
                                "a COPY row has {} fields, but {} columns were named",
                                row.len(),
                                copy.columns.len()
                            ),
                        ));
                    }
                    let mut fields = Vec::with_capacity(row.len());
                    for (value, column) in row.iter().zip(&copy.columns) {
                        fields.push(format!(
                            "{}: {}",
                            copy_identifier(&column.name),
                            copy_literal(value, &column.data_type)?
                        ));
                    }
                    objects.push(format!("{{ {} }}", fields.join(", ")));
                }
                let source = format!("{} | insert [{}]", copy.table, objects.join(", "));
                Ok(self.execute_spyd(&source, &[])?.affected)
            }
            sql::CopyFormat::Json => {
                let documents = parse_json_rows(&copy.data, &copy.columns)?;
                if documents.is_empty() {
                    return Ok(0);
                }
                let value = Value::Json(serde_json::Value::Array(documents));
                let source = format!("{} | insert $1", copy.table);
                Ok(self.execute_spyd(&source, &[value])?.affected)
            }
            // A binary format's values are already typed, so it is decoded to
            // values and written as a parameter rather than re-encoded as text:
            // the text of a `u64` above 2^53 read back through a float is not
            // the number the file held.
            sql::CopyFormat::Parquet
            | sql::CopyFormat::Arrow
            | sql::CopyFormat::Orc
            | sql::CopyFormat::Avro
            | sql::CopyFormat::Protobuf => {
                let rows = spyd_query::bulk::decode(&copy.format, &copy.data, &copy.columns)
                    .map_err(|error| {
                        SqlError::new(
                            "22P04",
                            format!("the {} input: {error}", copy.format_name()),
                        )
                    })?;
                self.copy_values(&copy, rows)
            }
        }
    }

    /// Write already-typed rows through the collection's insert.
    ///
    /// Each row is one parameter, and the values are the file's own, so a
    /// `Timestamp` stays a timestamp and a `u64` keeps its digits.
    fn copy_values(&self, copy: &CopyIn, rows: Vec<Vec<Value>>) -> Result<u64, SqlError> {
        if rows.is_empty() {
            return Ok(0);
        }
        let mut written = 0u64;
        for row in &rows {
            if row.len() != copy.columns.len() {
                return Err(SqlError::new(
                    "22P04",
                    format!(
                        "a copied row has {} values, but {} columns were named",
                        row.len(),
                        copy.columns.len()
                    ),
                ));
            }
            let object: serde_json::Map<String, serde_json::Value> = copy
                .columns
                .iter()
                .zip(row)
                .map(|(column, value)| (column.name.clone(), Self::json_of(value)))
                .collect();
            let source = format!("{} | insert $1", copy.table);
            written += self
                .execute_spyd(&source, &[Value::Json(serde_json::Value::Object(object))])?
                .affected;
        }
        Ok(written)
    }

    fn write_result(
        &mut self,
        result: &spyd_query::QueryResult,
        formats: &[i16],
        send_description: bool,
        tag_override: Option<&str>,
    ) -> Result<(), SqlError> {
        let columns: Vec<SqlColumn> = result
            .columns
            .iter()
            .map(|column| SqlColumn {
                name: column.name.clone(),
                data_type: column.data_type.clone(),
            })
            .collect();
        let tag = tag_override.map(str::to_owned).unwrap_or_else(|| {
            if !result.columns.is_empty() {
                format!("SELECT {}", result.rows.len())
            } else if let Some(message) = &result.message {
                if message.starts_with("inserted") || message.starts_with("wrote") {
                    format!("INSERT 0 {}", result.affected)
                } else {
                    message.to_ascii_uppercase()
                }
            } else if result.affected > 0 {
                format!("UPDATE {}", result.affected)
            } else {
                "SELECT 0".to_owned()
            }
        });
        self.write_rows(&columns, &result.rows, &tag, formats, send_description)
    }

    fn write_rows(
        &mut self,
        columns: &[SqlColumn],
        rows: &[Vec<Value>],
        tag: &str,
        formats: &[i16],
        send_description: bool,
    ) -> Result<(), SqlError> {
        if columns.is_empty() {
            return self.command_complete(tag);
        }
        let formats = resolve_formats(formats, columns.len());
        if send_description {
            self.row_description(columns, &formats)?;
        }
        for row in rows {
            self.data_row(row, columns, &formats)?;
        }
        self.command_complete(tag)
    }

    fn row_description(&mut self, columns: &[SqlColumn], formats: &[i16]) -> Result<(), SqlError> {
        row_description(&mut self.wire, columns, formats)
    }

    fn data_row(
        &mut self,
        row: &[Value],
        columns: &[SqlColumn],
        formats: &[i16],
    ) -> Result<(), SqlError> {
        data_row(&mut self.wire, row, columns, formats)
    }

    fn command_complete(&mut self, tag: &str) -> Result<(), SqlError> {
        let mut body = tag.as_bytes().to_vec();
        body.push(0);
        send_message(&mut self.wire, b'C', &body)
            .map_err(|error| SqlError::new("08006", error.to_string()))
    }

    fn parse(&mut self, body: &[u8]) -> io::Result<()> {
        let (name, rest) = read_c_string(body, 0);
        let (query, rest) = read_c_string(rest, 0);
        let mut cursor = Cursor::new(rest);
        let count = cursor.u16() as usize;
        let mut parameter_oids = Vec::with_capacity(count);
        for _ in 0..count {
            parameter_oids.push(cursor.u32());
        }
        let commands = match sql::translate(&self.database, &self.session, query) {
            Ok(commands) => commands,
            Err(error) => return self.send_error(error.code, &error.message),
        };
        let mut commands = commands.into_iter();
        let Some(command) = commands.next() else {
            return self.send_error("42601", "empty statement");
        };
        if commands.next().is_some() {
            return self.send_error("42601", "extended protocol accepts one statement");
        }
        let (command, parameter_types) = match command {
            Command::Spyd(source) => match self.database.prepare_as(&self.session, &source) {
                Ok(prepared) => {
                    let types = prepared.parameters().types.clone();
                    (StoredCommand::Spyd { source, prepared }, types)
                }
                Err(error) => {
                    let error = engine_error(error);
                    return self.send_error(error.code, &error.message);
                }
            },
            Command::Catalog(sql) => (StoredCommand::Catalog(sql), Vec::new()),
            Command::Rows { columns, rows, tag } => {
                (StoredCommand::Rows { columns, rows, tag }, Vec::new())
            }
            Command::CopyOut { .. }
            | Command::CopyOutFile { .. }
            | Command::CopyOutQuery { .. }
            | Command::CopyIn { .. }
            | Command::CopyInFile { .. }
            | Command::DeclareCursor { .. }
            | Command::FetchCursor { .. }
            | Command::CloseCursor { .. } => {
                return self.send_error("0A000", "COPY and cursors are simple-query statements");
            }
            Command::Begin { isolation } => (
                StoredCommand::Control(Control::Begin(isolation)),
                Vec::new(),
            ),
            Command::Commit => (StoredCommand::Control(Control::Commit), Vec::new()),
            Command::Rollback => (StoredCommand::Control(Control::Rollback), Vec::new()),
            Command::Savepoint(name) => {
                (StoredCommand::Control(Control::Savepoint(name)), Vec::new())
            }
            Command::RollbackToSavepoint(name) => (
                StoredCommand::Control(Control::RollbackToSavepoint(name)),
                Vec::new(),
            ),
            Command::ReleaseSavepoint(name) => (
                StoredCommand::Control(Control::ReleaseSavepoint(name)),
                Vec::new(),
            ),
            Command::Set => (StoredCommand::Control(Control::Set), Vec::new()),
            Command::SetSearchPath(path) => (
                StoredCommand::Control(Control::SetSearchPath(path)),
                Vec::new(),
            ),
            Command::SetTransaction { isolation, session } => (
                StoredCommand::Control(Control::SetTransaction { isolation, session }),
                Vec::new(),
            ),
            Command::CreateDatabase {
                name,
                if_not_exists,
            } => (
                StoredCommand::Control(Control::CreateDatabase {
                    name,
                    if_not_exists,
                }),
                Vec::new(),
            ),
            Command::DropDatabase { name, if_exists } => (
                StoredCommand::Control(Control::DropDatabase { name, if_exists }),
                Vec::new(),
            ),
            Command::Empty(tag) => (StoredCommand::Control(Control::Empty(tag)), Vec::new()),
        };
        self.statements.insert(
            name.to_owned(),
            StoredStatement {
                command,
                parameter_oids,
                parameter_types,
            },
        );
        send_message(&mut self.wire, b'1', &[])
    }

    fn bind(&mut self, body: &[u8]) -> io::Result<()> {
        let (portal, rest) = read_c_string(body, 0);
        let (statement, rest) = read_c_string(rest, 0);
        let Some(stored) = self.statements.get(statement) else {
            return self.send_error("26000", "prepared statement does not exist");
        };
        let mut cursor = Cursor::new(rest);
        let format_count = cursor.u16() as usize;
        let mut formats = Vec::with_capacity(format_count);
        for _ in 0..format_count {
            formats.push(cursor.u16());
        }
        let parameter_count = cursor.u16() as usize;
        let mut parameters = Vec::with_capacity(parameter_count);
        for index in 0..parameter_count {
            let length = cursor.i32();
            let bytes = if length < 0 {
                None
            } else {
                Some(cursor.bytes(length as usize).to_vec())
            };
            let format = if formats.is_empty() {
                0
            } else if formats.len() == 1 {
                formats[0]
            } else {
                formats.get(index).copied().unwrap_or(0)
            };
            let oid = stored.parameter_oids.get(index).copied().unwrap_or(0);
            let expected = stored
                .parameter_types
                .get(index)
                .and_then(|value| value.clone());
            let value = decode_parameter(oid, format as i16, bytes.as_deref(), expected.as_ref())
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
            parameters.push(value);
        }
        let result_count = cursor.u16() as usize;
        let mut result_formats = Vec::with_capacity(result_count);
        for _ in 0..result_count {
            result_formats.push(cursor.u16() as i16);
        }
        self.portals.insert(
            portal.to_owned(),
            Portal {
                statement: statement.to_owned(),
                parameters,
                result_formats,
                described: false,
                suspended: None,
                stream: None,
            },
        );
        send_message(&mut self.wire, b'2', &[])
    }

    fn describe(&mut self, body: &[u8]) -> io::Result<()> {
        let kind = *body.first().unwrap_or(&b'S');
        let (name, _) = read_c_string(body, 1);
        let (parameter_oids, columns, formats) = match kind {
            b'S' => {
                let Some(stored) = self.statements.get(name) else {
                    return self.send_error("26000", "prepared statement does not exist");
                };
                let count = stored
                    .parameter_oids
                    .len()
                    .max(stored.parameter_types.len());
                let mut parameters = Vec::with_capacity(2 + count * 4);
                parameters.extend_from_slice(&(count as u16).to_be_bytes());
                for index in 0..count {
                    let oid = stored
                        .parameter_oids
                        .get(index)
                        .copied()
                        .filter(|oid| *oid != 0)
                        .unwrap_or_else(|| {
                            stored
                                .parameter_types
                                .get(index)
                                .and_then(|value| value.as_ref())
                                .map(type_oid)
                                .unwrap_or(25)
                        });
                    parameters.extend_from_slice(&oid.to_be_bytes());
                }
                (Some(parameters), columns_of(&stored.command), Vec::new())
            }
            b'P' => {
                let Some(portal) = self.portals.get_mut(name) else {
                    return self.send_error("34000", "portal does not exist");
                };
                let Some(stored) = self.statements.get(&portal.statement) else {
                    return self.send_error("26000", "prepared statement does not exist");
                };
                portal.described = true;
                (
                    None,
                    columns_of(&stored.command),
                    portal.result_formats.clone(),
                )
            }
            _ => return self.send_error("08P01", "invalid describe target"),
        };
        if let Some(parameters) = parameter_oids {
            send_message(&mut self.wire, b't', &parameters)?;
        }
        if columns.is_empty() {
            return send_message(&mut self.wire, b'n', &[]);
        }
        let formats = resolve_formats(&formats, columns.len());
        self.row_description(&columns, &formats)
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error.message))
    }

    fn execute(&mut self, body: &[u8]) -> io::Result<()> {
        let (portal_name, rest) = read_c_string(body, 0);
        let mut cursor = Cursor::new(rest);
        let max_rows = cursor.i32();
        let Some(mut portal) = self.portals.remove(portal_name) else {
            return self.send_error("34000", "portal does not exist");
        };
        let described = portal.described;
        if let Some(stream) = portal.stream.take() {
            let send_description = !described;
            return self.write_stream_chunk(
                portal_name,
                portal,
                stream,
                max_rows,
                send_description,
            );
        }
        if let Some(suspended) = portal.suspended.take() {
            return self
                .write_portal_chunk(portal_name, portal, suspended, max_rows, false)
                .map_err(io_error);
        }
        if max_rows > 0
            && self.transaction_handle.is_none()
            && self
                .statements
                .get(&portal.statement)
                .is_some_and(|stored| {
                    matches!(
                        &stored.command,
                        StoredCommand::Spyd { prepared, .. } if prepared.is_query()
                    )
                })
        {
            let (source, prepared) = self
                .statements
                .get(&portal.statement)
                .and_then(|stored| match &stored.command {
                    StoredCommand::Spyd { source, prepared } => {
                        Some((source.clone(), prepared.clone()))
                    }
                    _ => None,
                })
                .expect("the portal names a prepared query");
            let token = CancellationToken::new();
            let _active = self.register_cancellation(&token);
            let mut result = self.database.execute_prepared_as(
                &self.session,
                &prepared,
                &portal.parameters,
                &HashMap::new(),
                Some(&token),
            );
            if result.as_ref().is_err_and(is_expired) {
                result = match self.database.prepare_as(&self.session, &source) {
                    Ok(prepared) => self.database.execute_prepared_as(
                        &self.session,
                        &prepared,
                        &portal.parameters,
                        &HashMap::new(),
                        Some(&token),
                    ),
                    Err(error) => Err(error),
                };
            }
            let result = match result.map_err(engine_error) {
                Ok(result) => result,
                Err(error) => return self.send_error(error.code, &error.message),
            };
            let tag = command_tag(&source, &result);
            let suspended = SuspendedPortal {
                columns: result
                    .columns
                    .iter()
                    .map(|column| SqlColumn {
                        name: column.name.clone(),
                        data_type: column.data_type.clone(),
                    })
                    .collect(),
                rows: result.rows,
                position: 0,
                tag,
            };
            return self
                .write_portal_chunk(portal_name, portal, suspended, max_rows, !described)
                .map_err(io_error);
        }
        let streaming = self.transaction_handle.is_none()
            && self
                .statements
                .get(&portal.statement)
                .is_some_and(|stored| {
                    matches!(
                        &stored.command,
                        StoredCommand::Spyd { prepared, .. } if prepared.is_query()
                    )
                });
        if streaming {
            let (source, prepared) = self
                .statements
                .get(&portal.statement)
                .and_then(|stored| match &stored.command {
                    StoredCommand::Spyd { source, prepared } => {
                        Some((source.clone(), prepared.clone()))
                    }
                    _ => None,
                })
                .expect("the streaming portal names a prepared query");
            let formats = portal.result_formats.clone();
            let mut result = self.stream_prepared_query(
                &prepared,
                &portal.parameters,
                formats.clone(),
                !described,
            );
            if result.as_ref().is_err_and(expired_sql) {
                let database = Arc::clone(&self.database);
                let session = self.session.clone();
                result = match database.prepare_as(&session, &source) {
                    Ok(prepared) => self.stream_prepared_query(
                        &prepared,
                        &portal.parameters,
                        formats,
                        !described,
                    ),
                    Err(error) => Err(engine_error(error)),
                };
            }
            return match result {
                Ok(result) => self
                    .command_complete(&format!("SELECT {}", result.affected))
                    .map_err(io_error),
                Err(error) => self.send_error(error.code, &error.message),
            };
        }
        enum Outcome {
            Result(spyd_query::QueryResult, Vec<i16>, String),
            Rows(Vec<SqlColumn>, Vec<Vec<Value>>, String, Vec<i16>),
            Control(Control),
            Error(SqlError),
        }
        let outcome = {
            let Some(stored) = self.statements.get(&portal.statement) else {
                return self.send_error("26000", "prepared statement does not exist");
            };
            match &stored.command {
                StoredCommand::Spyd { source, prepared } => {
                    let source = source.clone();
                    if self.transaction_handle.is_some() {
                        if max_rows == 0 {
                            return match self
                                .execute_transaction_stream(
                                    &source,
                                    &portal.parameters,
                                    portal.result_formats.clone(),
                                    !described,
                                )
                                .map_err(io_error)?
                            {
                                TxExecutionOutcome::Streamed(result) => self
                                    .command_complete(&format!("SELECT {}", result.affected))
                                    .map_err(io_error),
                                TxExecutionOutcome::Materialized(result) => {
                                    let tag = command_tag(&source, &result);
                                    self.write_result(
                                        &result,
                                        &portal.result_formats,
                                        !described,
                                        Some(&tag),
                                    )
                                    .map_err(io_error)
                                }
                            };
                        }
                        if prepared.is_query() {
                            let stream = StreamingPortal {
                                source: source.trim_end_matches(';').trim_end().to_owned(),
                                parameters: portal.parameters.clone(),
                                position: 0,
                            };
                            return self.write_stream_chunk(
                                portal_name,
                                portal,
                                stream,
                                max_rows,
                                !described,
                            );
                        }
                        let result = match self.execute_spyd(&source, &portal.parameters) {
                            Ok(result) => result,
                            Err(error) => return self.send_error(error.code, &error.message),
                        };
                        let tag = command_tag(&source, &result);
                        let suspended = SuspendedPortal {
                            columns: result
                                .columns
                                .iter()
                                .map(|column| SqlColumn {
                                    name: column.name.clone(),
                                    data_type: column.data_type.clone(),
                                })
                                .collect(),
                            rows: result.rows,
                            position: 0,
                            tag,
                        };
                        return self
                            .write_portal_chunk(
                                portal_name,
                                portal,
                                suspended,
                                max_rows,
                                !described,
                            )
                            .map_err(io_error);
                    }
                    let token = CancellationToken::new();
                    let _active = self.register_cancellation(&token);
                    let result = self.database.execute_prepared_as(
                        &self.session,
                        prepared,
                        &portal.parameters,
                        &HashMap::new(),
                        Some(&token),
                    );
                    match result {
                        Ok(result) => {
                            let tag = command_tag(&source, &result);
                            Outcome::Result(result, portal.result_formats.clone(), tag)
                        }
                        Err(error) if is_expired(&error) => {
                            match self.database.prepare_as(&self.session, &source) {
                                Ok(prepared) => match self.database.execute_prepared_as(
                                    &self.session,
                                    &prepared,
                                    &portal.parameters,
                                    &HashMap::new(),
                                    Some(&token),
                                ) {
                                    Ok(result) => {
                                        let tag = command_tag(&source, &result);
                                        Outcome::Result(result, portal.result_formats.clone(), tag)
                                    }
                                    Err(error) => Outcome::Error(engine_error(error)),
                                },
                                Err(error) => Outcome::Error(engine_error(error)),
                            }
                        }
                        Err(error) => Outcome::Error(engine_error(error)),
                    }
                }
                StoredCommand::Catalog(sql) => {
                    match sql::catalog_rows(&self.database, &self.session, sql, &portal.parameters)
                    {
                        Ok(Command::Rows { columns, rows, tag }) => {
                            Outcome::Rows(columns, rows, tag, portal.result_formats.clone())
                        }
                        Ok(_) => Outcome::Control(Control::Empty("SELECT 0")),
                        Err(error) => Outcome::Error(error),
                    }
                }
                StoredCommand::Rows { columns, rows, tag } => Outcome::Rows(
                    columns.clone(),
                    rows.clone(),
                    tag.clone(),
                    portal.result_formats.clone(),
                ),
                StoredCommand::Control(control) => Outcome::Control(control.clone()),
            }
        };
        match outcome {
            Outcome::Result(result, formats, tag) => self
                .write_result(&result, &formats, !described, Some(&tag))
                .map_err(io_error),
            Outcome::Rows(columns, rows, tag, formats) => self
                .write_rows(&columns, &rows, &tag, &formats, !described)
                .map_err(io_error),
            Outcome::Control(control) => self.control(control).map_err(io_error),
            Outcome::Error(error) => self.send_error(error.code, &error.message),
        }
    }

    fn write_stream_chunk(
        &mut self,
        name: &str,
        mut portal: Portal,
        mut stream: StreamingPortal,
        max_rows: i32,
        send_description: bool,
    ) -> io::Result<()> {
        let requested = if max_rows > 0 {
            max_rows as usize
        } else {
            1_024
        };
        let chunk = requested.clamp(1, 1_024);
        let query = format!(
            "{} | skip {} | take {}",
            stream.source,
            stream.position,
            chunk.saturating_add(1)
        );
        let result = match self.execute_spyd(&query, &stream.parameters) {
            Ok(result) => result,
            Err(error) => return self.send_error(error.code, &error.message),
        };
        let columns: Vec<SqlColumn> = result
            .columns
            .iter()
            .map(|column| SqlColumn {
                name: column.name.clone(),
                data_type: column.data_type.clone(),
            })
            .collect();
        let formats = resolve_formats(&portal.result_formats, columns.len());
        if send_description {
            row_description(&mut self.wire, &columns, &formats).map_err(io_error)?;
        }
        let take = result.rows.len().min(chunk);
        for row in &result.rows[..take] {
            data_row(&mut self.wire, row, &columns, &formats).map_err(io_error)?;
        }
        let position = stream.position.saturating_add(take);
        if result.rows.len() > chunk {
            stream.position = position;
            portal.described = true;
            portal.stream = Some(stream);
            self.portals.insert(name.to_owned(), portal);
            send_message(&mut self.wire, b's', &[])
                .map_err(|error| io::Error::new(io::ErrorKind::BrokenPipe, error.to_string()))
        } else {
            self.command_complete(&format!("SELECT {position}"))
                .map_err(io_error)
        }
    }

    fn write_portal_chunk(
        &mut self,
        name: &str,
        mut portal: Portal,
        suspended: SuspendedPortal,
        max_rows: i32,
        send_description: bool,
    ) -> Result<(), SqlError> {
        let SuspendedPortal {
            columns,
            rows,
            mut position,
            tag,
        } = suspended;
        let formats = resolve_formats(&portal.result_formats, columns.len());
        if send_description {
            self.row_description(&columns, &formats)?;
        }
        let remaining = rows.len().saturating_sub(position);
        let take = if max_rows > 0 {
            remaining.min(max_rows as usize)
        } else {
            remaining
        };
        for row in &rows[position..position + take] {
            self.data_row(row, &columns, &formats)?;
        }
        position += take;
        if position < rows.len() {
            portal.described = true;
            portal.suspended = Some(SuspendedPortal {
                columns,
                rows,
                position,
                tag,
            });
            self.portals.insert(name.to_owned(), portal);
            send_message(&mut self.wire, b's', &[])
                .map_err(|error| SqlError::new("08006", error.to_string()))
        } else {
            self.command_complete(&tag)
        }
    }

    fn reset_transaction_isolation(&mut self) {
        let default = self.session.default_transaction_isolation().to_owned();
        self.session = self.session.clone().with_transaction_isolation(default);
    }

    fn control(&mut self, control: Control) -> Result<(), SqlError> {
        match control {
            Control::Begin(isolation) => {
                if let Some(level) = isolation {
                    self.session = self
                        .session
                        .clone()
                        .with_transaction_isolation(level.as_str());
                }
                if self.transaction_handle.is_none() {
                    self.transaction_handle = Some(TxHandle::start(Arc::clone(&self.database)));
                }
                self.transaction = b'T';
                self.command_complete("BEGIN")
            }
            Control::Commit => {
                let handle = self.transaction_handle.take();
                self.transaction = b'I';
                self.cursors.clear();
                self.reset_transaction_isolation();
                if let Some(handle) = handle {
                    handle.commit().map_err(transaction_error)?;
                }
                self.flush_pending_notifications();
                self.command_complete("COMMIT")
            }
            Control::Rollback => {
                if let Some(handle) = self.transaction_handle.take() {
                    handle.rollback();
                }
                self.pending_notifications.clear();
                self.transaction = b'I';
                self.cursors.clear();
                self.reset_transaction_isolation();
                self.command_complete("ROLLBACK")
            }
            Control::SetTransaction {
                isolation,
                session: true,
            } => {
                self.session = self
                    .session
                    .clone()
                    .with_default_transaction_isolation(isolation.as_str());
                self.command_complete("SET")
            }
            Control::SetTransaction {
                isolation,
                session: false,
            } => {
                if self.transaction_handle.is_none() {
                    return Err(SqlError::new(
                        "25001",
                        "SET TRANSACTION can only be used in a transaction block",
                    ));
                }
                self.session = self
                    .session
                    .clone()
                    .with_transaction_isolation(isolation.as_str());
                self.command_complete("SET")
            }
            Control::Savepoint(name) => {
                let Some(handle) = &self.transaction_handle else {
                    return Err(SqlError::new(
                        "25P01",
                        "SAVEPOINT can only be used in a transaction block",
                    ));
                };
                handle.savepoint(&name).map_err(transaction_error)?;
                self.command_complete("SAVEPOINT")
            }
            Control::RollbackToSavepoint(name) => {
                let Some(handle) = &self.transaction_handle else {
                    return Err(SqlError::new(
                        "25P01",
                        "ROLLBACK TO SAVEPOINT can only be used in a transaction block",
                    ));
                };
                handle
                    .rollback_to_savepoint(&name)
                    .map_err(transaction_error)?;
                self.command_complete("ROLLBACK")
            }
            Control::ReleaseSavepoint(name) => {
                let Some(handle) = &self.transaction_handle else {
                    return Err(SqlError::new(
                        "25P01",
                        "RELEASE SAVEPOINT can only be used in a transaction block",
                    ));
                };
                handle.release_savepoint(&name).map_err(transaction_error)?;
                self.command_complete("RELEASE")
            }
            Control::Set => self.command_complete("SET"),
            Control::SetSearchPath(path) => {
                self.session = self.session.clone().with_search_path(path);
                self.command_complete("SET")
            }
            Control::CreateDatabase {
                name,
                if_not_exists,
            } => {
                if !self.database.may_manage_security(&self.session) {
                    return Err(SqlError::new(
                        "42501",
                        "permission denied to create a database",
                    ));
                }
                if self.databases.get(&name).is_some() {
                    if if_not_exists {
                        return self.command_complete("CREATE DATABASE");
                    }
                    return Err(SqlError::new(
                        "42P04",
                        format!("database `{name}` already exists"),
                    ));
                }
                self.databases
                    .create_database(&name, &self.database)
                    .map_err(|message| SqlError::new("42P04", message))?;
                self.command_complete("CREATE DATABASE")
            }
            Control::DropDatabase { name, if_exists } => {
                if !self.database.may_manage_security(&self.session) {
                    return Err(SqlError::new(
                        "42501",
                        "permission denied to drop a database",
                    ));
                }
                if self.databases.get(&name).is_none() {
                    if if_exists {
                        return self.command_complete("DROP DATABASE");
                    }
                    return Err(SqlError::new(
                        "3D000",
                        format!("database `{name}` does not exist"),
                    ));
                }
                self.databases
                    .drop_database(&name)
                    .map_err(|message| SqlError::new("55006", message))?;
                self.command_complete("DROP DATABASE")
            }
            Control::Empty(tag) => self.command_complete(tag),
        }
    }

    fn close_portal_or_statement(&mut self, body: &[u8]) -> io::Result<()> {
        let kind = *body.first().unwrap_or(&b'S');
        let (name, _) = read_c_string(body, 1);
        if kind == b'P' {
            self.portals.remove(name);
        } else {
            self.statements.remove(name);
            self.portals.retain(|_, portal| portal.statement != name);
        }
        send_message(&mut self.wire, b'3', &[])
    }
}

fn columns_of(command: &StoredCommand) -> Vec<SqlColumn> {
    match command {
        StoredCommand::Spyd { prepared, .. } => prepared
            .columns()
            .into_iter()
            .map(|column| SqlColumn {
                name: column.name,
                data_type: column.data_type,
            })
            .collect(),
        StoredCommand::Catalog(sql) => sql::catalog_columns(sql),
        StoredCommand::Rows { columns, .. } => columns.clone(),
        StoredCommand::Control(_) => Vec::new(),
    }
}

fn io_error(error: SqlError) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error.message)
}

fn copy_response_body(columns: usize) -> Vec<u8> {
    let count = u16::try_from(columns).unwrap_or(u16::MAX);
    let mut body = Vec::with_capacity(3 + usize::from(count) * 2);
    body.push(0);
    body.extend_from_slice(&count.to_be_bytes());
    for _ in 0..count {
        body.extend_from_slice(&0i16.to_be_bytes());
    }
    body
}

fn copy_identifier(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

fn copy_text(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        other => spyd_query::types::display(other),
    }
}

fn copy_csv(rows: &[Vec<Value>], columns: &[sql::CopyColumn], header: bool) -> Vec<u8> {
    let mut out = String::new();
    if header {
        out.push_str(
            &columns
                .iter()
                .map(|column| csv_field(&column.name))
                .collect::<Vec<_>>()
                .join(","),
        );
        out.push('\n');
    }
    for row in rows {
        out.push_str(
            &row.iter()
                .take(columns.len())
                .map(|value| csv_field(&copy_text(value)))
                .collect::<Vec<_>>()
                .join(","),
        );
        out.push('\n');
    }
    out.into_bytes()
}

fn csv_field(value: &str) -> String {
    if value
        .chars()
        .any(|character| matches!(character, ',' | '"' | '\n' | '\r'))
    {
        format!("\"{}\"", value.replace('"', "\"\""))
    } else {
        value.to_owned()
    }
}

fn copy_json(rows: &[Vec<Value>], columns: &[sql::CopyColumn]) -> Result<Vec<u8>, SqlError> {
    let mut documents = Vec::with_capacity(rows.len());
    for row in rows {
        if row.len() < columns.len() {
            return Err(SqlError::new(
                "XX000",
                "a COPY row has fewer columns than the result",
            ));
        }
        let mut document = serde_json::Map::with_capacity(columns.len());
        for (value, column) in row.iter().zip(columns) {
            document.insert(column.name.clone(), spyd_query::types::to_json(value));
        }
        documents.push(serde_json::Value::Object(document));
    }
    serde_json::to_vec(&serde_json::Value::Array(documents)).map_err(|error| {
        SqlError::new(
            "XX000",
            format!("the COPY output cannot be encoded: {error}"),
        )
    })
}

fn copy_bytes(
    result: &spyd_query::QueryResult,
    columns: &[sql::CopyColumn],
    format: sql::CopyFormat,
    header: bool,
) -> Result<Vec<u8>, SqlError> {
    match format {
        sql::CopyFormat::Csv => Ok(copy_csv(&result.rows, columns, header)),
        sql::CopyFormat::Json => copy_json(&result.rows, columns),
        sql::CopyFormat::Parquet
        | sql::CopyFormat::Arrow
        | sql::CopyFormat::Avro
        | sql::CopyFormat::Orc
        | sql::CopyFormat::Protobuf => spyd_query::bulk::encode(&format, columns, &result.rows)
            .map_err(|error| SqlError::new("58030", format!("the COPY output: {error}"))),
    }
}

fn write_copy_file(path: &Path, data: &[u8]) -> Result<(), SqlError> {
    let parent = path
        .parent()
        .ok_or_else(|| SqlError::new("22023", "the COPY target has no parent"))?;
    let name = path
        .file_name()
        .ok_or_else(|| SqlError::new("22023", "the COPY target has no name"))?;
    let stamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos())
        .unwrap_or(0);
    for _ in 0..64 {
        let sequence = COPY_TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let temporary = parent.join(format!(
            ".{}.spyd-copy-{}-{stamp}-{sequence}",
            name.to_string_lossy(),
            std::process::id()
        ));
        let mut file = match OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)
        {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => {
                return Err(SqlError::new(
                    "58030",
                    format!("the COPY target cannot be written: {error}"),
                ));
            }
        };
        let written = file
            .write_all(data)
            .and_then(|()| file.flush())
            .and_then(|()| {
                drop(file);
                fs::rename(&temporary, path)
            });
        if let Err(error) = written {
            let _ = fs::remove_file(&temporary);
            return Err(SqlError::new(
                "58030",
                format!("the COPY target cannot be written: {error}"),
            ));
        }
        return Ok(());
    }
    Err(SqlError::new(
        "58030",
        "a temporary COPY file name cannot be allocated",
    ))
}

fn parse_csv(data: &[u8]) -> Result<Vec<Vec<String>>, SqlError> {
    let data =
        std::str::from_utf8(data).map_err(|_| SqlError::new("22P04", "COPY input is not UTF-8"))?;
    let characters: Vec<char> = data.chars().collect();
    let mut rows = Vec::new();
    let mut row = Vec::new();
    let mut field = String::new();
    let mut quoted = false;
    let mut index = 0;
    while index < characters.len() {
        let character = characters[index];
        if quoted {
            if character == '"' {
                if characters.get(index + 1) == Some(&'"') {
                    field.push('"');
                    index += 2;
                } else {
                    quoted = false;
                    index += 1;
                }
            } else {
                field.push(character);
                index += 1;
            }
            continue;
        }
        match character {
            '"' if field.is_empty() => {
                quoted = true;
                index += 1;
            }
            ',' => {
                row.push(std::mem::take(&mut field));
                index += 1;
            }
            '\n' => {
                row.push(std::mem::take(&mut field));
                rows.push(std::mem::take(&mut row));
                index += 1;
            }
            '\r' => {
                row.push(std::mem::take(&mut field));
                rows.push(std::mem::take(&mut row));
                index += 1;
                if characters.get(index) == Some(&'\n') {
                    index += 1;
                }
            }
            other => {
                field.push(other);
                index += 1;
            }
        }
    }
    if quoted {
        return Err(SqlError::new("22P04", "a quoted COPY field is not closed"));
    }
    if !field.is_empty() || !row.is_empty() {
        row.push(field);
        rows.push(row);
    }
    Ok(rows)
}

fn parse_json_rows(
    data: &[u8],
    columns: &[sql::CopyColumn],
) -> Result<Vec<serde_json::Value>, SqlError> {
    let parsed = serde_json::from_slice::<serde_json::Value>(data);
    let values = match parsed {
        Ok(serde_json::Value::Array(values)) => values,
        Ok(serde_json::Value::Object(value)) => vec![serde_json::Value::Object(value)],
        Ok(_) => {
            return Err(SqlError::new(
                "22P04",
                "COPY JSON input is an object or an array of objects",
            ));
        }
        Err(_) => {
            let mut values = Vec::new();
            for line in data.split(|byte| *byte == b'\n') {
                let line = line.strip_suffix(b"\r").unwrap_or(line);
                if line.iter().all(u8::is_ascii_whitespace) {
                    continue;
                }
                let value = serde_json::from_slice::<serde_json::Value>(line).map_err(|error| {
                    SqlError::new("22P04", format!("a COPY JSON line is invalid: {error}"))
                })?;
                values.push(value);
            }
            values
        }
    };
    let mut documents = Vec::with_capacity(values.len());
    for value in values {
        let serde_json::Value::Object(object) = value else {
            return Err(SqlError::new("22P04", "a COPY JSON row is an object"));
        };
        let mut document = serde_json::Map::with_capacity(columns.len());
        for column in columns {
            if let Some(value) = object.get(&column.name) {
                document.insert(column.name.clone(), value.clone());
            }
        }
        documents.push(serde_json::Value::Object(document));
    }
    Ok(documents)
}

fn copy_literal(value: &str, data_type: &DataType) -> Result<String, SqlError> {
    if value == "\\N" {
        return Ok("null".to_owned());
    }
    let valid = match data_type {
        DataType::Bool => matches!(value.to_ascii_lowercase().as_str(), "true" | "false"),
        DataType::U8 | DataType::U16 | DataType::U32 | DataType::U64 => {
            value.parse::<u64>().is_ok()
        }
        DataType::I8 | DataType::I16 | DataType::I32 | DataType::I64 => {
            value.parse::<i64>().is_ok()
        }
        DataType::F32 | DataType::F64 | DataType::Decimal { .. } => value.parse::<f64>().is_ok(),
        DataType::Json => serde_json::from_str::<serde_json::Value>(value).is_ok(),
        _ => true,
    };
    if !valid {
        return Err(SqlError::new(
            "22P02",
            format!("`{value}` is not a {data_type} value"),
        ));
    }
    Ok(match data_type {
        DataType::Bool
        | DataType::U8
        | DataType::U16
        | DataType::U32
        | DataType::U64
        | DataType::I8
        | DataType::I16
        | DataType::I32
        | DataType::I64
        | DataType::F32
        | DataType::F64
        | DataType::Decimal { .. }
        | DataType::Json => value.to_owned(),
        _ => quote_spyd_string(value),
    })
}

fn quote_spyd_string(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for character in value.chars() {
        match character {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\0' => out.push_str("\\0"),
            other => out.push(other),
        }
    }
    out.push('"');
    out
}

fn command_tag(source: &str, result: &spyd_query::QueryResult) -> String {
    if source.starts_with("create collection") {
        "CREATE TABLE".to_owned()
    } else if source.starts_with("drop collection") {
        "DROP TABLE".to_owned()
    } else if source.starts_with("create index") || source.starts_with("create unique index") {
        "CREATE INDEX".to_owned()
    } else if source.starts_with("alter collection") {
        "ALTER TABLE".to_owned()
    } else if source.contains(" | insert ") || source.starts_with("insert ") {
        format!("INSERT 0 {}", result.affected)
    } else if source.contains(" | set ") {
        format!("UPDATE {}", result.affected)
    } else if source.ends_with(" | delete") {
        format!("DELETE {}", result.affected)
    } else if !result.columns.is_empty() {
        format!("SELECT {}", result.rows.len())
    } else {
        "SELECT 0".to_owned()
    }
}

fn resolve_formats(formats: &[i16], count: usize) -> Vec<i16> {
    if formats.is_empty() {
        vec![0; count]
    } else if formats.len() == 1 {
        vec![formats[0]; count]
    } else {
        let mut out = formats.to_vec();
        out.resize(count, 0);
        out
    }
}

fn c_string(body: &[u8], offset: usize) -> Option<String> {
    let (value, _) = read_c_string(body, offset);
    if value.is_empty() {
        None
    } else {
        Some(value.to_owned())
    }
}

fn read_c_string(body: &[u8], offset: usize) -> (&str, &[u8]) {
    let rest = body.get(offset..).unwrap_or_default();
    let end = rest
        .iter()
        .position(|byte| *byte == 0)
        .unwrap_or(rest.len());
    (
        std::str::from_utf8(&rest[..end]).unwrap_or_default(),
        rest.get(end + 1..).unwrap_or_default(),
    )
}

struct Cursor<'a> {
    body: &'a [u8],
    offset: usize,
}

impl<'a> Cursor<'a> {
    fn new(body: &'a [u8]) -> Cursor<'a> {
        Cursor { body, offset: 0 }
    }

    fn bytes(&mut self, count: usize) -> &'a [u8] {
        let end = (self.offset + count).min(self.body.len());
        let bytes = &self.body[self.offset..end];
        self.offset = end;
        bytes
    }

    fn u16(&mut self) -> u16 {
        let bytes = self.bytes(2);
        u16::from_be_bytes([
            bytes.first().copied().unwrap_or(0),
            bytes.get(1).copied().unwrap_or(0),
        ])
    }

    fn u32(&mut self) -> u32 {
        let bytes = self.bytes(4);
        u32::from_be_bytes([
            bytes.first().copied().unwrap_or(0),
            bytes.get(1).copied().unwrap_or(0),
            bytes.get(2).copied().unwrap_or(0),
            bytes.get(3).copied().unwrap_or(0),
        ])
    }

    fn i32(&mut self) -> i32 {
        self.u32() as i32
    }
}

fn transaction_error(error: SpydError) -> SqlError {
    if matches!(
        error,
        SpydError::Replication { .. } | SpydError::Query(_) | SpydError::Security(_)
    ) {
        engine_error(error)
    } else {
        SqlError::new("25000", error.to_string())
    }
}

fn engine_error(error: SpydError) -> SqlError {
    match error {
        SpydError::Replication {
            message,
            outcome_unknown,
        } => SqlError::new(if outcome_unknown { "08007" } else { "57P03" }, message),
        SpydError::Query(spyd_core::error::QueryError::SerializationConflict(message)) => {
            SqlError::new("40001", message)
        }
        SpydError::Query(spyd_core::error::QueryError::LockUnavailable(message)) => {
            SqlError::new("55P03", message)
        }
        SpydError::Query(spyd_core::error::QueryError::DeadlockDetected(message)) => {
            SqlError::new("40P01", message)
        }
        SpydError::Query(spyd_core::error::QueryError::PermissionDenied(message)) => {
            SqlError::new("42501", message)
        }
        SpydError::Query(query) => {
            let message = query.to_string();
            let code = if message.contains("does not exist") {
                "42P01"
            } else if message.contains("permission") || message.contains("not allowed") {
                "42501"
            } else if message.contains("nullable side of an outer join")
                || message.contains("cannot lock")
            {
                "0A000"
            } else if message.contains("unique") {
                "23505"
            } else if message.contains("cancelled") {
                "57014"
            } else if message.contains("syntax") || message.contains("type error") {
                "42601"
            } else {
                "42000"
            };
            SqlError::new(code, message)
        }
        SpydError::Transaction(error) => SqlError::new("40001", error.to_string()),
        SpydError::Security(error) => SqlError::new("42501", error.to_string()),
        other => SqlError::new("XX000", other.to_string()),
    }
}

fn is_expired(error: &SpydError) -> bool {
    error.to_string().contains("prepared") && error.to_string().contains("expired")
}

fn expired_sql(error: &SqlError) -> bool {
    error.message.contains("prepared") && error.message.contains("expired")
}

fn column_type_oid(column: &SqlColumn) -> u32 {
    match column.name.as_str() {
        "cols" | "elements" | "elements_is_expr" | "elements_opclass" => 1009,
        _ => type_oid(&column.data_type),
    }
}

/// The wire identifier of a column's type.
///
/// One table answers this, in `spyd_query::type_catalog`, so the identifier a
/// result column carries is the same one the server's type list reports. Two
/// mappings that agreed until one was edited would make a client read a column
/// as a type the server does not have.
fn type_oid(data_type: &DataType) -> u32 {
    spyd_query::type_catalog::oid(data_type)
}

fn type_size(data_type: &DataType) -> i16 {
    spyd_query::type_catalog::size(data_type)
}

fn encode_array(items: &[Value], element: &DataType) -> String {
    let mut out = String::from("{");
    for (index, item) in items.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        if matches!(item, Value::Null) {
            out.push_str("NULL");
            continue;
        }
        let text = encode_text(item, element);
        let quote = text.is_empty()
            || text.eq_ignore_ascii_case("null")
            || text
                .chars()
                .any(|ch| matches!(ch, ',' | '{' | '}' | '"' | '\\' | ' ' | '\t' | '\n'));
        if quote {
            out.push('"');
            for ch in text.chars() {
                if ch == '"' || ch == '\\' {
                    out.push('\\');
                }
                out.push(ch);
            }
            out.push('"');
        } else {
            out.push_str(&text);
        }
    }
    out.push('}');
    out
}

fn encode_text(value: &Value, data_type: &DataType) -> String {
    match value {
        Value::Null => String::new(),
        Value::Composite(_) => "composite".to_owned(),
        Value::Array(items) => match data_type {
            DataType::Array { element } => encode_array(items, element),
            _ => encode_array(items, &DataType::Text),
        },
        Value::Bool(value) => {
            if *value {
                "t".to_owned()
            } else {
                "f".to_owned()
            }
        }
        Value::U8(value) => value.to_string(),
        Value::U16(value) => value.to_string(),
        Value::U32(value) => value.to_string(),
        Value::U64(value) => value.to_string(),
        Value::I8(value) => value.to_string(),
        Value::I16(value) => value.to_string(),
        Value::I32(value) => value.to_string(),
        Value::I64(value) => value.to_string(),
        Value::F32(value) => value.to_string(),
        Value::F64(value) => value.to_string(),
        Value::Decimal { mantissa, scale } => spyd_query::types::format_decimal(*mantissa, *scale),
        Value::String(value) | Value::Text(value) => value.to_string(),
        Value::Bytes(value) => {
            let mut out = String::from("\\x");
            for byte in value.iter() {
                out.push_str(&format!("{byte:02x}"));
            }
            out
        }
        Value::Timestamp(value) => DateTime::<Utc>::from_timestamp_micros(*value)
            .map(|time| time.format("%Y-%m-%d %H:%M:%S%.6f+00").to_string())
            .unwrap_or_default(),
        Value::Date(value) => NaiveDate::from_ymd_opt(1970, 1, 1)
            .and_then(|date| {
                if *value >= 0 {
                    date.checked_add_days(chrono::Days::new(*value as u64))
                } else {
                    date.checked_sub_days(chrono::Days::new((-*value) as u64))
                }
            })
            .map(|date| date.format("%Y-%m-%d").to_string())
            .unwrap_or_default(),
        Value::Json(value) => value.to_string(),
        Value::Uuid(bytes) => spyd_core::types::uuid::format(bytes),
        Value::Inet(address) => address.text(),
        Value::Cidr(network) => network.text(),
        Value::Macaddr(address) => address.text(),
        Value::Bit(bits) => bits.text(),
        Value::Xml(document) => document.as_str().to_owned(),
        Value::Range(range) => range.to_string(),
        Value::Vector(value) => format!("{:?}", value.as_ref()),
        Value::GeoPoint { lat, lng } => format!("({lat},{lng})"),
        Value::Enum(index) => match data_type {
            DataType::Enum { variants } => variants
                .get(*index as usize)
                .map(|value| value.to_string())
                .unwrap_or_default(),
            _ => index.to_string(),
        },
    }
}

fn encode_binary(value: &Value, data_type: &DataType) -> Result<Vec<u8>, SqlError> {
    match value {
        Value::Bool(value) => Ok(vec![u8::from(*value)]),
        Value::I8(value) => Ok(value.to_be_bytes().to_vec()),
        Value::I16(value) => Ok(value.to_be_bytes().to_vec()),
        Value::I32(value) => Ok(value.to_be_bytes().to_vec()),
        Value::I64(value) => Ok(value.to_be_bytes().to_vec()),
        Value::U8(value) => Ok(value.to_be_bytes().to_vec()),
        Value::U16(value) => Ok(value.to_be_bytes().to_vec()),
        Value::U32(value) => Ok(value.to_be_bytes().to_vec()),
        Value::U64(value) => Ok(value.to_be_bytes().to_vec()),
        Value::F32(value) => Ok(value.to_bits().to_be_bytes().to_vec()),
        Value::F64(value) => Ok(value.to_bits().to_be_bytes().to_vec()),
        Value::Timestamp(value) => Ok(value.to_be_bytes().to_vec()),
        Value::Date(value) => Ok(value.to_be_bytes().to_vec()),
        Value::String(value) | Value::Text(value) => Ok(value.as_bytes().to_vec()),
        Value::Bytes(value) => Ok(value.to_vec()),
        // A uuid goes on the wire as its sixteen bytes, which is the form
        // that PostgreSQL 2950 defines for the binary result format.
        Value::Uuid(bytes) => Ok(bytes.to_vec()),
        // The binary form of an address is the one PostgreSQL 869 and 650
        // define: the family, the prefix, whether it is a network, the length
        // of the address, and the address itself.
        Value::Inet(address) => Ok(encode_binary_network(&address.network(), false)),
        Value::Cidr(network) => Ok(encode_binary_network(&network.network(), true)),
        Value::Macaddr(address) => Ok(address.bytes().to_vec()),
        // The binary form of a bit string is its length in bits and its
        // packed bits, as PostgreSQL 1560 and 1562 define it.
        Value::Bit(bits) => {
            let mut out = Vec::with_capacity(4 + bits.bytes().len());
            out.extend_from_slice(&(bits.len() as i32).to_be_bytes());
            out.extend_from_slice(bits.bytes());
            Ok(out)
        }
        Value::Xml(document) => Ok(document.as_str().as_bytes().to_vec()),
        other => Err(SqlError::new(
            "0A000",
            format!("binary result format for {data_type:?} is not supported: {other:?}"),
        )),
    }
}

/// The family byte that PostgreSQL gives the family of an address.
fn pg_family(family: spyd_core::types::network::Family) -> u8 {
    use spyd_core::types::network::Family;
    match family {
        Family::V4 => 2,
        Family::V6 => 3,
    }
}

fn family_of_pg(tag: u8) -> Option<spyd_core::types::network::Family> {
    use spyd_core::types::network::Family;
    match tag {
        2 => Some(Family::V4),
        3 => Some(Family::V6),
        _ => None,
    }
}

/// The binary form of an address or a network: family, prefix, is-network,
/// address length, and the address.
fn encode_binary_network(network: &spyd_core::types::network::Network, is_cidr: bool) -> Vec<u8> {
    let address = network.address();
    let mut out = Vec::with_capacity(4 + address.len());
    out.push(pg_family(network.family()));
    out.push(network.prefix());
    out.push(u8::from(is_cidr));
    out.push(address.len() as u8);
    out.extend_from_slice(address);
    out
}

/// Read the binary form of an address or a network, and whether the sender
/// said it is a network.
fn decode_binary_network(
    bytes: &[u8],
) -> Result<(spyd_core::types::network::Network, bool), String> {
    use spyd_core::types::network::Network;
    if bytes.len() < 4 {
        return Err("a binary address is at least four bytes".to_owned());
    }
    let family = family_of_pg(bytes[0]).ok_or_else(|| "unknown address family".to_owned())?;
    let prefix = bytes[1];
    let is_cidr = match bytes[2] {
        0 => false,
        1 => true,
        _ => return Err("a binary address says neither inet nor cidr".to_owned()),
    };
    let length = usize::from(bytes[3]);
    if length != family.bytes() || bytes.len() != 4 + length {
        return Err("a binary address has the wrong number of bytes".to_owned());
    }
    Network::new(family, &bytes[4..], prefix)
        .map(|network| (network, is_cidr))
        .ok_or_else(|| "a binary address has a prefix longer than its family".to_owned())
}

/// Read a binary bit string: its length in bits, then its packed bits.
fn decode_binary_bits(bytes: &[u8]) -> Result<Value, String> {
    if bytes.len() < 4 {
        return Err("a binary bit string starts with its length".to_owned());
    }
    let length = i32::from_be_bytes(bytes[..4].try_into().expect("four bytes"));
    let Ok(length) = u32::try_from(length) else {
        return Err("a binary bit string has a negative length".to_owned());
    };
    let packed = &bytes[4..];
    if packed.len() != spyd_core::types::bits::packed_len(length) {
        return Err("a binary bit string has the wrong number of bytes".to_owned());
    }
    spyd_core::types::bits::BitString::from_packed(packed.to_vec(), length)
        .map(Value::Bit)
        .ok_or_else(|| "a binary bit string has a bit set beyond its length".to_owned())
}

fn decode_parameter(
    oid: u32,
    format: i16,
    bytes: Option<&[u8]>,
    expected: Option<&DataType>,
) -> Result<Value, String> {
    let Some(bytes) = bytes else {
        return Ok(Value::Null);
    };
    if format == 1 {
        return decode_binary_parameter(oid, bytes, expected);
    }
    let text = std::str::from_utf8(bytes).map_err(|_| "parameter is not UTF-8".to_owned())?;
    if let Some(expected) = expected {
        return decode_text_expected(expected, text);
    }
    decode_text_oid(oid, text)
}

fn decode_text_expected(data_type: &DataType, text: &str) -> Result<Value, String> {
    match data_type {
        DataType::Bool => match text {
            "t" | "true" | "1" => Ok(Value::Bool(true)),
            "f" | "false" | "0" => Ok(Value::Bool(false)),
            _ => Err("invalid boolean".to_owned()),
        },
        DataType::U8 => text.parse().map(Value::U8).map_err(|e| e.to_string()),
        DataType::U16 => text.parse().map(Value::U16).map_err(|e| e.to_string()),
        DataType::U32 => text.parse().map(Value::U32).map_err(|e| e.to_string()),
        DataType::U64 => text.parse().map(Value::U64).map_err(|e| e.to_string()),
        DataType::I8 => text.parse().map(Value::I8).map_err(|e| e.to_string()),
        DataType::I16 => text.parse().map(Value::I16).map_err(|e| e.to_string()),
        DataType::I32 => text.parse().map(Value::I32).map_err(|e| e.to_string()),
        DataType::I64 => text.parse().map(Value::I64).map_err(|e| e.to_string()),
        DataType::F32 => text.parse().map(Value::F32).map_err(|e| e.to_string()),
        DataType::F64 => text.parse().map(Value::F64).map_err(|e| e.to_string()),
        DataType::Timestamp => parse_timestamp(text).map(Value::Timestamp),
        DataType::Date => parse_date(text).map(Value::Date),
        DataType::Uuid => spyd_core::types::uuid::parse(text)
            .map(Value::Uuid)
            .ok_or_else(|| "invalid input syntax for type uuid".to_owned()),
        DataType::Inet => spyd_core::types::network::Inet::parse(text)
            .map(Value::Inet)
            .ok_or_else(|| "invalid input syntax for type inet".to_owned()),
        DataType::Cidr => spyd_core::types::network::Cidr::parse(text)
            .map(Value::Cidr)
            .ok_or_else(|| "invalid input syntax for type cidr".to_owned()),
        DataType::Macaddr => spyd_core::types::network::Macaddr::parse(text)
            .map(Value::Macaddr)
            .ok_or_else(|| "invalid input syntax for type macaddr".to_owned()),
        DataType::Bit { length } => {
            let bits = spyd_core::types::bits::BitString::parse(text)
                .ok_or_else(|| "invalid input syntax for type bit".to_owned())?;
            if bits.len() != *length {
                return Err(format!(
                    "bit string length {} does not match type bit({length})",
                    bits.len()
                ));
            }
            Ok(Value::Bit(bits))
        }
        DataType::VarBit { max_len } => {
            let bits = spyd_core::types::bits::BitString::parse(text)
                .ok_or_else(|| "invalid input syntax for type bit varying".to_owned())?;
            let limit = max_len.unwrap_or(spyd_core::types::bits::MAX_BITS);
            if bits.len() > limit {
                return Err(format!(
                    "bit string length {} exceeds type varbit({limit})",
                    bits.len()
                ));
            }
            Ok(Value::Bit(bits))
        }
        DataType::Xml => spyd_core::types::xml::Xml::parse(text)
            .map(Value::Xml)
            .map_err(|error| format!("invalid XML: {error}")),
        DataType::Range { kind } => spyd_core::types::range::RangeValue::parse(*kind, text)
            .map(|range| Value::Range(Arc::new(range)))
            .map_err(|error| error.to_string()),
        DataType::Decimal { .. } => parse_decimal(text),
        _ => Ok(Value::Text(text.into())),
    }
}

fn decode_text_oid(oid: u32, text: &str) -> Result<Value, String> {
    match oid {
        16 => decode_text_expected(&DataType::Bool, text),
        20 | 21 | 23 => text.parse().map(Value::I64).map_err(|e| e.to_string()),
        700 => text.parse().map(Value::F32).map_err(|e| e.to_string()),
        701 => text.parse().map(Value::F64).map_err(|e| e.to_string()),
        1082 => parse_date(text).map(Value::Date),
        1114 => parse_timestamp(text).map(Value::Timestamp),
        2950 => spyd_core::types::uuid::parse(text)
            .map(Value::Uuid)
            .ok_or_else(|| "invalid input syntax for type uuid".to_owned()),
        869 => spyd_core::types::network::Inet::parse(text)
            .map(Value::Inet)
            .ok_or_else(|| "invalid input syntax for type inet".to_owned()),
        650 => spyd_core::types::network::Cidr::parse(text)
            .map(Value::Cidr)
            .ok_or_else(|| "invalid input syntax for type cidr".to_owned()),
        829 => spyd_core::types::network::Macaddr::parse(text)
            .map(Value::Macaddr)
            .ok_or_else(|| "invalid input syntax for type macaddr".to_owned()),
        1560 | 1562 => spyd_core::types::bits::BitString::parse(text)
            .map(Value::Bit)
            .ok_or_else(|| "invalid input syntax for type bit".to_owned()),
        142 => spyd_core::types::xml::Xml::parse(text)
            .map(Value::Xml)
            .map_err(|error| format!("invalid XML: {error}")),
        1700 => parse_decimal(text),
        3904 | 3926 | 3912 | 3908 => {
            let kind = match oid {
                3904 => spyd_core::types::range::RangeKind::Int4,
                3926 => spyd_core::types::range::RangeKind::Int8,
                3912 => spyd_core::types::range::RangeKind::Date,
                _ => spyd_core::types::range::RangeKind::Timestamp,
            };
            spyd_core::types::range::RangeValue::parse(kind, text)
                .map(|range| Value::Range(Arc::new(range)))
                .map_err(|error| error.to_string())
        }
        _ => Ok(Value::Text(text.into())),
    }
}

fn decode_binary_parameter(
    oid: u32,
    bytes: &[u8],
    expected: Option<&DataType>,
) -> Result<Value, String> {
    if let Some(expected) = expected
        && let Ok(value) = decode_binary_expected(expected, bytes)
    {
        return Ok(value);
    }
    match oid {
        16 if bytes.len() == 1 => Ok(Value::Bool(bytes[0] != 0)),
        20 if bytes.len() == 8 => Ok(Value::I64(i64::from_be_bytes(bytes.try_into().unwrap()))),
        21 if bytes.len() == 2 => Ok(Value::I16(i16::from_be_bytes(bytes.try_into().unwrap()))),
        23 if bytes.len() == 4 => Ok(Value::I32(i32::from_be_bytes(bytes.try_into().unwrap()))),
        700 if bytes.len() == 4 => Ok(Value::F32(f32::from_bits(u32::from_be_bytes(
            bytes.try_into().unwrap(),
        )))),
        701 if bytes.len() == 8 => Ok(Value::F64(f64::from_bits(u64::from_be_bytes(
            bytes.try_into().unwrap(),
        )))),
        1114 if bytes.len() == 8 => Ok(Value::Timestamp(i64::from_be_bytes(
            bytes.try_into().unwrap(),
        ))),
        1082 if bytes.len() == 4 => Ok(Value::Date(i32::from_be_bytes(bytes.try_into().unwrap()))),
        2950 if bytes.len() == 16 => Ok(Value::Uuid(bytes.try_into().expect("sixteen uuid bytes"))),
        869 | 650 => {
            let (network, is_cidr) = decode_binary_network(bytes)?;
            if is_cidr {
                Ok(Value::Cidr(
                    spyd_core::types::network::Cidr::from_network(network).ok_or_else(|| {
                        "a binary cidr has a bit set beyond its prefix".to_owned()
                    })?,
                ))
            } else {
                Ok(Value::Inet(spyd_core::types::network::Inet::from_network(
                    network,
                )))
            }
        }
        829 if bytes.len() == 6 => Ok(Value::Macaddr(
            spyd_core::types::network::Macaddr::from_bytes(
                bytes.try_into().expect("six mac bytes"),
            ),
        )),
        1560 | 1562 => decode_binary_bits(bytes),
        0 => match bytes.len() {
            1 => Ok(Value::Bool(bytes[0] != 0)),
            2 => Ok(Value::I16(i16::from_be_bytes(bytes.try_into().unwrap()))),
            4 => Ok(Value::I32(i32::from_be_bytes(bytes.try_into().unwrap()))),
            8 => Ok(Value::I64(i64::from_be_bytes(bytes.try_into().unwrap()))),
            _ => Ok(Value::Bytes(bytes.to_vec().into())),
        },
        _ => match bytes.len() {
            1 => Ok(Value::Bool(bytes[0] != 0)),
            2 => Ok(Value::I16(i16::from_be_bytes(bytes.try_into().unwrap()))),
            4 => Ok(Value::I32(i32::from_be_bytes(bytes.try_into().unwrap()))),
            8 => Ok(Value::I64(i64::from_be_bytes(bytes.try_into().unwrap()))),
            _ => Err(format!("unsupported binary parameter type {oid}")),
        },
    }
}

fn decode_binary_expected(data_type: &DataType, bytes: &[u8]) -> Result<Value, String> {
    match data_type {
        DataType::Bool if bytes.len() == 1 => Ok(Value::Bool(bytes[0] != 0)),
        DataType::I8 if bytes.len() == 1 => Ok(Value::I8(bytes[0] as i8)),
        DataType::I16 if bytes.len() == 2 => {
            Ok(Value::I16(i16::from_be_bytes(bytes.try_into().unwrap())))
        }
        DataType::I32 if bytes.len() == 4 => {
            Ok(Value::I32(i32::from_be_bytes(bytes.try_into().unwrap())))
        }
        DataType::I64 => match bytes.len() {
            2 => Ok(Value::I16(i16::from_be_bytes(bytes.try_into().unwrap()))),
            4 => Ok(Value::I32(i32::from_be_bytes(bytes.try_into().unwrap()))),
            8 => Ok(Value::I64(i64::from_be_bytes(bytes.try_into().unwrap()))),
            _ => Err("invalid binary i64".to_owned()),
        },
        DataType::U8 if bytes.len() == 1 => Ok(Value::U8(bytes[0])),
        DataType::U16 if bytes.len() == 2 => {
            Ok(Value::U16(u16::from_be_bytes(bytes.try_into().unwrap())))
        }
        DataType::U32 if bytes.len() == 4 => {
            Ok(Value::U32(u32::from_be_bytes(bytes.try_into().unwrap())))
        }
        DataType::U64 => match bytes.len() {
            2 => Ok(Value::U16(u16::from_be_bytes(bytes.try_into().unwrap()))),
            4 => Ok(Value::U32(u32::from_be_bytes(bytes.try_into().unwrap()))),
            8 => Ok(Value::U64(u64::from_be_bytes(bytes.try_into().unwrap()))),
            _ => Err("invalid binary u64".to_owned()),
        },
        DataType::F32 if bytes.len() == 4 => Ok(Value::F32(f32::from_bits(u32::from_be_bytes(
            bytes.try_into().unwrap(),
        )))),
        DataType::F64 if bytes.len() == 8 => Ok(Value::F64(f64::from_bits(u64::from_be_bytes(
            bytes.try_into().unwrap(),
        )))),
        DataType::Timestamp if bytes.len() == 8 => Ok(Value::Timestamp(i64::from_be_bytes(
            bytes.try_into().unwrap(),
        ))),
        DataType::Date if bytes.len() == 4 => {
            Ok(Value::Date(i32::from_be_bytes(bytes.try_into().unwrap())))
        }
        DataType::Uuid if bytes.len() == 16 => {
            Ok(Value::Uuid(bytes.try_into().expect("sixteen uuid bytes")))
        }
        DataType::Uuid => Err("a binary uuid is exactly sixteen bytes".to_owned()),
        DataType::Inet | DataType::Cidr => {
            let (network, _) = decode_binary_network(bytes)?;
            if matches!(data_type, DataType::Cidr) {
                Ok(Value::Cidr(
                    spyd_core::types::network::Cidr::from_network(network).ok_or_else(|| {
                        "a binary cidr has a bit set beyond its prefix".to_owned()
                    })?,
                ))
            } else {
                Ok(Value::Inet(spyd_core::types::network::Inet::from_network(
                    network,
                )))
            }
        }
        DataType::Macaddr if bytes.len() == 6 => Ok(Value::Macaddr(
            spyd_core::types::network::Macaddr::from_bytes(
                bytes.try_into().expect("six mac bytes"),
            ),
        )),
        DataType::Macaddr => Err("a binary mac address is exactly six bytes".to_owned()),
        DataType::Bit { .. } | DataType::VarBit { .. } => {
            let value = decode_binary_bits(bytes)?;
            let Value::Bit(bits) = &value else {
                return Err("a binary bit string is expected".to_owned());
            };
            match data_type {
                DataType::Bit { length } if bits.len() != *length => Err(format!(
                    "bit string length {} does not match type bit({length})",
                    bits.len()
                )),
                DataType::VarBit { max_len } => {
                    let limit = max_len.unwrap_or(spyd_core::types::bits::MAX_BITS);
                    if bits.len() > limit {
                        Err(format!(
                            "bit string length {} exceeds type varbit({limit})",
                            bits.len()
                        ))
                    } else {
                        Ok(value)
                    }
                }
                _ => Ok(value),
            }
        }
        DataType::Xml => Ok(Value::Xml(
            spyd_core::types::xml::Xml::parse(
                std::str::from_utf8(bytes).map_err(|_| "a document is not UTF-8".to_owned())?,
            )
            .map_err(|error| format!("invalid XML: {error}"))?,
        )),
        DataType::String { .. } | DataType::Text => Ok(Value::Text(
            std::str::from_utf8(bytes)
                .map_err(|_| "binary text is not UTF-8".to_owned())?
                .into(),
        )),
        _ => Err(format!("unsupported binary parameter for {data_type:?}")),
    }
}

fn parse_date(text: &str) -> Result<i32, String> {
    let date = NaiveDate::parse_from_str(text, "%Y-%m-%d").map_err(|e| e.to_string())?;
    Ok((date - NaiveDate::from_ymd_opt(1970, 1, 1).unwrap()).num_days() as i32)
}

fn parse_timestamp(text: &str) -> Result<i64, String> {
    if let Ok(time) = DateTime::parse_from_rfc3339(text) {
        return Ok(time.timestamp_micros());
    }
    if let Ok(time) = chrono::NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f") {
        return Ok(Utc.from_utc_datetime(&time).timestamp_micros());
    }
    Err("invalid timestamp".to_owned())
}

fn parse_decimal(text: &str) -> Result<Value, String> {
    let negative = text.starts_with('-');
    let text = text.trim_start_matches(['-', '+']);
    let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
    let scale = fraction.len().min(u8::MAX as usize) as u8;
    let mut digits = String::with_capacity(whole.len() + fraction.len());
    digits.push_str(whole);
    digits.push_str(fraction);
    let mantissa: i128 = digits.parse().map_err(|_| "invalid decimal".to_owned())?;
    Ok(Value::Decimal {
        mantissa: if negative { -mantissa } else { mantissa },
        scale,
    })
}

#[cfg(test)]
mod replication_tests {
    use super::*;
    use std::sync::atomic::Ordering;

    #[test]
    fn replication_session_gate_expires_cached_state_on_role_or_epoch_change() {
        let (_dir, db, gate) = crate::test_replication::fixture();
        let mut epoch = None;
        check_replication_session(&db, &mut epoch).unwrap();
        check_replication_session(&db, &mut epoch).unwrap();
        gate.term.fetch_add(1, Ordering::AcqRel);
        assert!(check_replication_session(&db, &mut epoch).is_err());
        let mut fresh = None;
        check_replication_session(&db, &mut fresh).unwrap();
        gate.leading.store(false, Ordering::Release);
        assert!(check_replication_session(&db, &mut fresh).is_err());
    }

    #[test]
    fn a_lost_completion_barrier_preserves_the_write_outcome_warning() {
        let (_dir, db, gate) = crate::test_replication::fixture();
        db.synchronize_replication().unwrap();
        gate.lose_after_commit.store(true, Ordering::Release);
        let error = db
            .execute("items | get id=1 | set { value: 20 }")
            .unwrap_err();
        assert!(matches!(
            error,
            SpydError::Replication {
                outcome_unknown: true,
                ..
            }
        ));
        gate.leading.store(true, Ordering::Release);
        assert_eq!(
            db.execute("items | pick value").unwrap().rows,
            vec![vec![Value::I64(20)]]
        );
    }

    #[test]
    fn transaction_actor_preserves_unknown_commit_outcome() {
        let (_dir, db, gate) = crate::test_replication::fixture();
        let handle = TxHandle::start(db.clone());
        handle
            .execute(
                &Session::system(),
                "items | get id=1 | set { value: 20 }",
                &[],
                None,
            )
            .unwrap();
        gate.uncertain_next.store(true, Ordering::Release);
        let error = handle.commit().unwrap_err();
        assert!(matches!(
            &error,
            SpydError::Replication {
                outcome_unknown: true,
                ..
            }
        ));
        assert_eq!(transaction_error(error).code, "08007");
        assert_eq!(
            db.execute("items | pick value").unwrap().rows,
            vec![vec![Value::I64(20)]]
        );
    }
}
