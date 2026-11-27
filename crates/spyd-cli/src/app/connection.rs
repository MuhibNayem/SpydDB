//! One statement interface over SpydWire, HTTP, gRPC, and an embedded store.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use serde_json::{Value as JsonValue, json};
use spyd_core::types::datum::Value;

use super::error::{CliError, CliResult};
use super::http::HttpEndpoint;
use super::result::{Cell, ResultSet};
use crate::tls::TlsSettings;
use crate::{Client, ConnectOptions, TransactionAction, WireAuth};

/// Where statements run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Target {
    /// A SpydWire listener, plain (`spydwire://`) or TLS (`spydwires://`).
    Wire { address: String, tls: bool },
    /// The HTTP query API.
    Http(String),
    /// The gRPC API, plain (`grpc://`) or TLS (`grpcs://`).
    Grpc { url: String, tls: bool },
    /// A data directory opened in this process, with the system session.
    Embedded(PathBuf),
}

impl Target {
    /// Parse a target URL.
    pub fn parse(url: &str) -> CliResult<Target> {
        if let Some(rest) = url.strip_prefix("spydwires://") {
            return Ok(Target::Wire {
                address: rest.trim_end_matches('/').to_owned(),
                tls: true,
            });
        }
        if let Some(rest) = url.strip_prefix("spydwire://") {
            return Ok(Target::Wire {
                address: rest
                    .split('?')
                    .next()
                    .unwrap_or(rest)
                    .trim_end_matches('/')
                    .to_owned(),
                tls: false,
            });
        }
        if url.starts_with("http://") || url.starts_with("https://") {
            return Ok(Target::Http(url.to_owned()));
        }
        if let Some(rest) = url.strip_prefix("grpcs://") {
            return Ok(Target::Grpc {
                url: format!("https://{}", rest.trim_end_matches('/')),
                tls: true,
            });
        }
        if let Some(rest) = url.strip_prefix("grpc://") {
            return Ok(Target::Grpc {
                url: format!("http://{}", rest.trim_end_matches('/')),
                tls: false,
            });
        }
        if let Some(path) = url.strip_prefix("embedded:") {
            return Ok(Target::Embedded(PathBuf::from(path)));
        }
        Err(CliError::Usage(format!(
            "`{url}` is not a target: use spydwire://, spydwires://, http(s)://, grpc(s)://, or \
             embedded:<dir>"
        )))
    }

    /// A short name for prompts and `\conninfo`.
    pub fn describe(&self) -> String {
        match self {
            Target::Wire { address, tls } => {
                format!(
                    "{}://{address}",
                    if *tls { "spydwires" } else { "spydwire" }
                )
            }
            Target::Http(url) => url.clone(),
            Target::Grpc { url, .. } => url
                .replacen("https://", "grpcs://", 1)
                .replacen("http://", "grpc://", 1),
            Target::Embedded(path) => format!("embedded:{}", path.display()),
        }
    }
}

/// How the caller proves who it is.
#[derive(Clone, PartialEq, Eq)]
pub enum Credential {
    Token(String),
    Scram { user: String, password: String },
    Password { user: String, password: String },
    None,
}

impl std::fmt::Debug for Credential {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Credential::Token(_) => formatter.write_str("Token(<redacted>)"),
            Credential::Scram { user, .. } => write!(formatter, "Scram({user})"),
            Credential::Password { user, .. } => write!(formatter, "Password({user})"),
            Credential::None => formatter.write_str("None"),
        }
    }
}

/// Set by Ctrl-C while a statement runs.
#[derive(Clone, Default)]
pub struct Interrupt(Arc<AtomicBool>);

impl Interrupt {
    pub fn is_set(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
    pub fn set(&self) {
        self.0.store(true, Ordering::Release);
    }
    pub fn clear(&self) {
        self.0.store(false, Ordering::Release);
    }
}

/// Statements against one target.
pub trait Session {
    /// Run one statement with positional parameters (`$1`, `$2`, ...).
    fn execute(
        &mut self,
        sql: &str,
        parameters: &[Value],
        interrupt: &Interrupt,
    ) -> CliResult<ResultSet>;
    /// Make `database` the database later statements use.
    fn use_database(&mut self, database: &str) -> CliResult<()>;
    /// Begin, commit, or roll back an explicit transaction.
    fn transaction(&mut self, action: TransactionAction) -> CliResult<()>;
    /// Whether Ctrl-C can stop a running statement on this target.
    fn cancellable(&self) -> bool;
    /// The catalog document over this connection, when the target carries
    /// one; `None` sends the caller to the HTTP API.
    fn catalog(&mut self) -> Option<CliResult<JsonValue>> {
        None
    }
}

/// Open a session to `target`.
pub fn open(
    target: &Target,
    credential: &Credential,
    tls: &TlsSettings,
    database: Option<&str>,
    timeout: Duration,
) -> CliResult<Box<dyn Session>> {
    match target {
        Target::Wire {
            address,
            tls: secure,
        } => {
            let auth = match credential {
                Credential::Token(token) => WireAuth::Token(token.clone()),
                Credential::Scram { user, password } => WireAuth::Scram {
                    user: user.clone(),
                    password: password.clone(),
                },
                Credential::Password { user, password } => WireAuth::Password {
                    user: user.clone(),
                    password: password.clone(),
                },
                Credential::None => {
                    return Err(CliError::Auth(
                        "SpydWire needs a credential: --token / SPYD_TOKEN, or --user with \
                         --auth scram"
                            .to_owned(),
                    ));
                }
            };
            let options = ConnectOptions {
                address: address.clone(),
                auth,
                tls: secure.then(|| tls.clone()),
                database: database.map(str::to_owned),
                timeout,
            };
            let client = Client::open(&options).map_err(connection_error)?;
            Ok(Box::new(WireSession { client, options }))
        }
        Target::Http(url) => {
            let mut endpoint = HttpEndpoint::parse(url, tls, timeout)?;
            endpoint.token = http_token(credential)?;
            endpoint.database = database.map(str::to_owned);
            Ok(Box::new(HttpSession { endpoint }))
        }
        Target::Grpc { url, tls: secure } => {
            let token = http_token(credential)?;
            Ok(Box::new(GrpcSession::connect(
                url, *secure, tls, token, database, timeout,
            )?))
        }
        Target::Embedded(directory) => {
            let mut config = spyd_core::config::SpydConfig::default();
            config.storage.data_dir = directory.clone();
            let database_handle =
                spyd_query::Database::open(&config).map_err(CliError::from_spyd)?;
            Ok(Box::new(EmbeddedSession {
                database: database_handle,
            }))
        }
    }
}

fn connection_error(error: spyd_core::SpydError) -> CliError {
    match error {
        spyd_core::SpydError::Io(error) => CliError::Connection(error.to_string()),
        other => CliError::from_spyd(other),
    }
}

/// HTTP and gRPC carry a bearer token; a password is exchanged for one with
/// `spyd login` first.
fn http_token(credential: &Credential) -> CliResult<Option<String>> {
    match credential {
        Credential::Token(token) => Ok(Some(token.clone())),
        Credential::None => Ok(None),
        Credential::Scram { .. } | Credential::Password { .. } => Err(CliError::Usage(
            "HTTP and gRPC authenticate with a bearer token: run `spyd login` (which caches a \
             session token) or pass --token"
                .to_owned(),
        )),
    }
}

fn random_id() -> u64 {
    let mut bytes = [0u8; 8];
    let _ = getrandom::getrandom(&mut bytes);
    u64::from_le_bytes(bytes) >> 1
}

// ---------------------------------------------------------------- SpydWire

struct WireSession {
    client: Client,
    /// How to open a second connection, which sends a cancel while this one
    /// waits for its statement.
    options: ConnectOptions,
}

impl Session for WireSession {
    fn execute(
        &mut self,
        sql: &str,
        parameters: &[Value],
        interrupt: &Interrupt,
    ) -> CliResult<ResultSet> {
        let started = Instant::now();
        let id = random_id();
        let mut cancelled = false;
        let outcome = std::thread::scope(|scope| {
            let client = &mut self.client;
            let worker = scope.spawn(move || client.execute_as(id, sql, parameters));
            while !worker.is_finished() {
                if interrupt.is_set() && !cancelled {
                    cancelled = true;
                    // A second connection of the same user names the
                    // statement by its random id.
                    if let Ok(mut canceller) = Client::open(&self.options) {
                        let _ = canceller.cancel(id);
                    }
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            worker.join().unwrap_or_else(|_| {
                Err(spyd_core::SpydError::Internal(
                    "the query worker panicked".to_owned(),
                ))
            })
        });
        let outcome = outcome.map_err(|error| match error {
            _ if cancelled => CliError::Interrupted,
            spyd_core::SpydError::Query(error) => CliError::Server {
                status: 400,
                code: "query_error".to_owned(),
                message: error.to_string(),
            },
            other => connection_error(other),
        })?;
        Ok(ResultSet {
            columns: outcome
                .columns
                .iter()
                .map(|column| (column.name.clone(), format!("{:?}", column.data_type)))
                .collect(),
            rows: outcome
                .rows
                .iter()
                .map(|row| row.iter().map(Cell::from_value).collect())
                .collect(),
            affected: outcome.affected,
            message: outcome.message,
            elapsed_micros: Some(started.elapsed().as_micros() as u64),
        })
    }

    fn use_database(&mut self, database: &str) -> CliResult<()> {
        self.client
            .use_database(database)
            .map_err(CliError::from_spyd)?;
        self.options.database = Some(database.to_owned());
        Ok(())
    }

    fn transaction(&mut self, action: TransactionAction) -> CliResult<()> {
        self.client.transaction(action).map_err(CliError::from_spyd)
    }

    fn cancellable(&self) -> bool {
        true
    }

    fn catalog(&mut self) -> Option<CliResult<JsonValue>> {
        Some(self.client.catalog().map_err(|error| match error {
            spyd_core::SpydError::Query(error) => CliError::Server {
                status: 400,
                code: "query_error".to_owned(),
                message: error.to_string(),
            },
            other => connection_error(other),
        }))
    }
}

// ---------------------------------------------------------------- HTTP

struct HttpSession {
    endpoint: HttpEndpoint,
}

/// Turn the JSON answer of `/v1/query` (and `/v1/cluster/query`) into a
/// [`ResultSet`].
pub fn result_from_json(body: &JsonValue) -> ResultSet {
    let columns = body["columns"]
        .as_array()
        .map(|columns| {
            columns
                .iter()
                .map(|column| {
                    (
                        column["name"].as_str().unwrap_or("").to_owned(),
                        column["data_type"].as_str().unwrap_or("").to_owned(),
                    )
                })
                .collect()
        })
        .unwrap_or_default();
    let rows = body["rows"]
        .as_array()
        .map(|rows| {
            rows.iter()
                .map(|row| {
                    row.as_array()
                        .map(|cells| cells.iter().map(Cell::from_json).collect())
                        .unwrap_or_default()
                })
                .collect()
        })
        .unwrap_or_default();
    ResultSet {
        columns,
        rows,
        affected: body["affected"].as_u64().unwrap_or(0),
        message: body["message"].as_str().map(str::to_owned),
        elapsed_micros: body["elapsed_ms"].as_u64().map(|ms| ms * 1_000),
    }
}

impl Session for HttpSession {
    fn execute(
        &mut self,
        sql: &str,
        parameters: &[Value],
        interrupt: &Interrupt,
    ) -> CliResult<ResultSet> {
        let query_id = random_id();
        let body = json!({
            "sql": sql,
            "parameters": parameters,
            "query_id": query_id,
        });
        let endpoint = self.endpoint.clone();
        let (sender, receiver) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = sender.send(endpoint.call("POST", "/v1/query", Some(&body)));
        });
        let mut cancelled = false;
        loop {
            match receiver.recv_timeout(Duration::from_millis(50)) {
                Ok(reply) => {
                    let reply = reply?;
                    if cancelled && reply.status >= 400 {
                        return Err(CliError::Interrupted);
                    }
                    return Ok(result_from_json(&reply.into_json()?));
                }
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                    if interrupt.is_set() && !cancelled {
                        cancelled = true;
                        let _ = self
                            .endpoint
                            .call("POST", &format!("/v1/cancel/{query_id}"), None);
                    }
                }
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                    return Err(CliError::Other("the query worker stopped".to_owned()));
                }
            }
        }
    }

    fn use_database(&mut self, database: &str) -> CliResult<()> {
        let mut probe = self.endpoint.clone();
        probe.database = Some(database.to_owned());
        probe.call("GET", "/v1/session", None)?.into_json()?;
        self.endpoint.database = Some(database.to_owned());
        Ok(())
    }

    fn transaction(&mut self, _action: TransactionAction) -> CliResult<()> {
        Err(CliError::Usage(
            "the HTTP API runs each request on its own; use a SpydWire target for an interactive \
             transaction, or `begin ... commit` inside one statement"
                .to_owned(),
        ))
    }

    fn cancellable(&self) -> bool {
        true
    }

    fn catalog(&mut self) -> Option<CliResult<JsonValue>> {
        Some(
            self.endpoint
                .call("GET", "/v1/catalog", None)
                .and_then(|reply| reply.into_json()),
        )
    }
}

// ---------------------------------------------------------------- gRPC

use spyd_server::grpc::pb;

struct GrpcSession {
    runtime: tokio::runtime::Runtime,
    client: pb::spyddb_client::SpyddbClient<tonic::transport::Channel>,
    token: Option<String>,
    database: Option<String>,
}

impl GrpcSession {
    fn connect(
        url: &str,
        secure: bool,
        tls: &TlsSettings,
        token: Option<String>,
        database: Option<&str>,
        timeout: Duration,
    ) -> CliResult<GrpcSession> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| CliError::Other(format!("the gRPC runtime cannot start: {error}")))?;
        let mut endpoint = tonic::transport::Endpoint::from_shared(url.to_owned())
            .map_err(|error| CliError::Usage(format!("`{url}` is not a gRPC URL: {error}")))?
            .timeout(timeout)
            .connect_timeout(timeout);
        if secure {
            let ca = tls.ca.as_ref().ok_or_else(|| {
                CliError::Usage("a grpcs:// target needs --ca with the server's CA".to_owned())
            })?;
            let read = |path: &PathBuf| {
                std::fs::read(path)
                    .map_err(|error| CliError::Usage(format!("{}: {error}", path.display())))
            };
            let mut config = tonic::transport::ClientTlsConfig::new()
                .ca_certificate(tonic::transport::Certificate::from_pem(read(ca)?));
            if let Some(name) = &tls.server_name {
                config = config.domain_name(name.clone());
            }
            if let (Some(cert), Some(key)) = (&tls.client_certificate, &tls.client_key) {
                config = config.identity(tonic::transport::Identity::from_pem(
                    read(cert)?,
                    read(key)?,
                ));
            }
            endpoint = endpoint
                .tls_config(config)
                .map_err(|error| CliError::Connection(format!("gRPC TLS: {error}")))?;
        }
        let channel = runtime
            .block_on(endpoint.connect())
            .map_err(|error| CliError::Connection(format!("{url}: {error}")))?;
        Ok(GrpcSession {
            runtime,
            client: pb::spyddb_client::SpyddbClient::new(channel),
            token,
            database: database.map(str::to_owned),
        })
    }

    fn request<T>(&self, message: T) -> CliResult<tonic::Request<T>> {
        let mut request = tonic::Request::new(message);
        if let Some(token) = &self.token {
            let value = format!("Bearer {token}")
                .parse()
                .map_err(|_| CliError::Usage("the token is not valid ASCII".to_owned()))?;
            request.metadata_mut().insert("authorization", value);
        }
        Ok(request)
    }
}

fn grpc_status(status: tonic::Status) -> CliError {
    use tonic::Code;
    let message = status.message().to_owned();
    match status.code() {
        Code::Unauthenticated | Code::PermissionDenied => CliError::Auth(message),
        Code::NotFound => CliError::NotFound(message),
        Code::Unavailable => CliError::Connection(message),
        Code::Cancelled => CliError::Interrupted,
        code => CliError::Server {
            status: 0,
            code: format!("{code:?}"),
            message,
        },
    }
}

fn to_pb(value: &Value) -> pb::Value {
    use pb::value::Kind;
    let kind = match value {
        Value::Null => Kind::NullValue(0),
        Value::Bool(value) => Kind::BoolValue(*value),
        Value::I8(value) => Kind::IntValue(i64::from(*value)),
        Value::I16(value) => Kind::IntValue(i64::from(*value)),
        Value::I32(value) => Kind::IntValue(i64::from(*value)),
        Value::I64(value) => Kind::IntValue(*value),
        Value::U8(value) => Kind::UintValue(u64::from(*value)),
        Value::U16(value) => Kind::UintValue(u64::from(*value)),
        Value::U32(value) => Kind::UintValue(u64::from(*value)),
        Value::U64(value) => Kind::UintValue(*value),
        Value::F32(value) => Kind::FloatValue(*value),
        Value::F64(value) => Kind::DoubleValue(*value),
        Value::Json(value) => Kind::JsonValue(value.to_string()),
        Value::Bytes(value) => Kind::BytesValue(value.to_vec()),
        Value::String(value) => Kind::StringValue(value.to_string()),
        other => Kind::TextValue(other.to_string()),
    };
    pb::Value { kind: Some(kind) }
}

fn from_pb(value: &pb::Value) -> Cell {
    use pb::value::Kind;
    match &value.kind {
        None | Some(Kind::NullValue(_)) => Cell::Null,
        Some(Kind::BoolValue(value)) => Cell::Bool(*value),
        Some(Kind::IntValue(value)) => Cell::Int(i128::from(*value)),
        Some(Kind::UintValue(value)) => Cell::Int(i128::from(*value)),
        Some(Kind::FloatValue(value)) => Cell::Float(f64::from(*value)),
        Some(Kind::DoubleValue(value)) => Cell::Float(*value),
        Some(Kind::StringValue(text)) | Some(Kind::TextValue(text)) => Cell::Text(text.clone()),
        Some(Kind::JsonValue(text)) => serde_json::from_str(text)
            .map(Cell::Json)
            .unwrap_or_else(|_| Cell::Text(text.clone())),
        Some(Kind::BytesValue(bytes)) => Cell::Text(format!(
            "\\x{}",
            bytes
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        )),
        Some(Kind::TimestampValue(micros)) => Cell::Int(i128::from(*micros)),
        Some(Kind::DateValue(days)) => Cell::Int(i128::from(*days)),
        Some(Kind::VectorValue(vector)) => Cell::Json(json!(vector.values)),
        Some(Kind::GeoPointValue(point)) => {
            Cell::Json(json!({ "lat": point.lat, "lng": point.lng }))
        }
        Some(Kind::ArrayValue(array)) => Cell::Json(JsonValue::Array(
            array
                .values
                .iter()
                .map(|value| from_pb(value).to_json())
                .collect(),
        )),
        Some(other) => Cell::Text(format!("{other:?}")),
    }
}

impl Session for GrpcSession {
    fn execute(
        &mut self,
        sql: &str,
        parameters: &[Value],
        interrupt: &Interrupt,
    ) -> CliResult<ResultSet> {
        let query_id = random_id();
        let message = pb::ExecuteRequest {
            sql: sql.to_owned(),
            parameters: parameters.iter().map(to_pb).collect(),
            query_id,
            database: self.database.clone().unwrap_or_default(),
        };
        let request = self.request(message)?;
        let cancel = self.request(pb::CancelRequest { query_id })?;
        let mut client = self.client.clone();
        let mut canceller = self.client.clone();
        let interrupt = interrupt.clone();
        let answer = self.runtime.block_on(async move {
            let call = client.execute(request);
            tokio::pin!(call);
            let mut cancel = Some(cancel);
            loop {
                tokio::select! {
                    answer = &mut call => return answer,
                    () = tokio::time::sleep(Duration::from_millis(50)) => {
                        if interrupt.is_set()
                            && let Some(cancel) = cancel.take()
                        {
                            let _ = canceller.cancel(cancel).await;
                        }
                    }
                }
            }
        });
        let response = answer.map_err(grpc_status)?.into_inner();
        Ok(ResultSet {
            columns: response
                .columns
                .iter()
                .map(|column| (column.name.clone(), column.data_type.clone()))
                .collect(),
            rows: response
                .rows
                .iter()
                .map(|row| row.values.iter().map(from_pb).collect())
                .collect(),
            affected: response.affected,
            message: (!response.message.is_empty()).then_some(response.message),
            elapsed_micros: Some(response.elapsed_micros),
        })
    }

    fn use_database(&mut self, database: &str) -> CliResult<()> {
        self.database = Some(database.to_owned());
        Ok(())
    }

    fn transaction(&mut self, _action: TransactionAction) -> CliResult<()> {
        Err(CliError::Usage(
            "gRPC runs each call on its own; use a SpydWire target for an interactive transaction"
                .to_owned(),
        ))
    }

    fn cancellable(&self) -> bool {
        true
    }

    fn catalog(&mut self) -> Option<CliResult<JsonValue>> {
        let read = || -> CliResult<JsonValue> {
            let request = self.request(pb::CatalogRequest {
                database: self.database.clone().unwrap_or_default(),
            })?;
            let mut client = self.client.clone();
            let response = self
                .runtime
                .block_on(client.catalog(request))
                .map_err(grpc_status)?
                .into_inner();
            serde_json::from_str(&response.document).map_err(|error| {
                CliError::Other(format!(
                    "the server sent a catalog that is not JSON: {error}"
                ))
            })
        };
        Some(read())
    }
}

/// `Health` over gRPC, for `spyd health` against a gRPC target.
pub fn grpc_health(
    url: &str,
    secure: bool,
    tls: &TlsSettings,
    timeout: Duration,
) -> CliResult<JsonValue> {
    let session = GrpcSession::connect(url, secure, tls, None, None, timeout)?;
    let mut client = session.client.clone();
    let response = session
        .runtime
        .block_on(client.health(pb::HealthRequest {}))
        .map_err(grpc_status)?
        .into_inner();
    Ok(json!({
        "status": response.status,
        "ready": response.ready,
        "draining": response.draining,
        "active_requests": response.active_requests,
        "version": response.version,
        "uptime_seconds": response.uptime_seconds,
        "default_database": response.default_database,
    }))
}

// ---------------------------------------------------------------- embedded

struct EmbeddedSession {
    database: spyd_query::Database,
}

impl Session for EmbeddedSession {
    fn execute(
        &mut self,
        sql: &str,
        parameters: &[Value],
        interrupt: &Interrupt,
    ) -> CliResult<ResultSet> {
        let started = Instant::now();
        let token = spyd_query::CancellationToken::new();
        let database = &self.database;
        let result = std::thread::scope(|scope| {
            let worker = scope.spawn(|| {
                database.execute_with_as_cancellable(
                    &spyd_query::security::Session::system(),
                    sql,
                    parameters,
                    &token,
                )
            });
            while !worker.is_finished() {
                if interrupt.is_set() {
                    token.cancel();
                }
                std::thread::sleep(Duration::from_millis(20));
            }
            worker.join().unwrap_or_else(|_| {
                Err(spyd_core::SpydError::Internal(
                    "the query worker panicked".to_owned(),
                ))
            })
        });
        let result = result.map_err(|error| match error {
            spyd_core::SpydError::Query(spyd_core::error::QueryError::Cancelled) => {
                CliError::Interrupted
            }
            error => CliError::Server {
                status: 400,
                code: "query_error".to_owned(),
                message: error.to_string(),
            },
        })?;
        Ok(ResultSet {
            columns: result
                .columns
                .iter()
                .map(|column| (column.name.clone(), format!("{:?}", column.data_type)))
                .collect(),
            rows: result
                .rows
                .iter()
                .map(|row| row.iter().map(Cell::from_value).collect())
                .collect(),
            affected: result.affected,
            message: result.message,
            elapsed_micros: Some(started.elapsed().as_micros() as u64),
        })
    }

    fn use_database(&mut self, _database: &str) -> CliResult<()> {
        Err(CliError::Usage(
            "an embedded store is one database; open another directory instead".to_owned(),
        ))
    }

    fn transaction(&mut self, _action: TransactionAction) -> CliResult<()> {
        Err(CliError::Usage(
            "use `begin ... commit` inside one statement against an embedded store".to_owned(),
        ))
    }

    fn cancellable(&self) -> bool {
        true
    }

    fn catalog(&mut self) -> Option<CliResult<JsonValue>> {
        Some(
            spyd_server::catalog_document(&self.database, &spyd_query::security::Session::system())
                .map_err(CliError::from_spyd),
        )
    }
}
