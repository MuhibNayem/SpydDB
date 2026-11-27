//! Non-blocking background database worker supporting Embedded and SpydWire connections.
//!
//! All I/O, query execution, schema introspection, telemetry polling, checkpointing,
//! and live backups run on a dedicated worker thread so the GUI stays 60–120 FPS fluid.

use std::collections::HashMap;
use std::io::{BufReader, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread;
use std::time::{Duration, Instant};

use rustls::pki_types::ServerName;
use rustls::pki_types::pem::PemObject;
use rustls::{ClientConfig, ClientConnection, RootCertStore, StreamOwned};
use spyd_core::config::SpydConfig;
use spyd_core::types::datum::Value;
use spyd_query::catalog::IndexKind;
use spyd_query::security::Session;
use spyd_query::{CancellationToken, Database, QueryResult};
use spyd_wire::{Column, DEFAULT_MAX_FRAME_BYTES, Request, Response};

use crate::profile::{ConnectionProfile, ConnectionTarget, WireAuth, resolve_secret};

/// Whether a query runs normally, with `explain`, or with `explain analyze`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExplainMode {
    None,
    Explain,
    ExplainAnalyze,
}

/// Commands sent from the UI thread to the background worker.
#[derive(Debug)]
pub enum BackendCommand {
    Connect(ConnectionProfile),
    Disconnect,
    ExecuteQuery {
        tab_id: u64,
        sql: String,
        parameters: Vec<Value>,
        explain_mode: ExplainMode,
    },
    RefreshSchema,
    RefreshTelemetry,
    Ping,
    SeedDemoData,
    Checkpoint,
    BackupTo(PathBuf),
    Shutdown,
}

/// Metadata for a single field in a collection.
#[derive(Debug, Clone)]
pub struct FieldMeta {
    pub name: String,
    pub data_type: String,
    pub is_primary: bool,
    pub nullable: bool,
    pub encrypted: bool,
    pub auto_increment: bool,
}

/// Metadata for a collection shown in the Object Explorer.
#[derive(Debug, Clone)]
pub struct CollectionMeta {
    pub schema: String,
    pub name: String,
    pub field_count: u64,
    pub index_count: u64,
    pub is_columnar: bool,
    pub fields: Vec<FieldMeta>,
    pub indexes: Vec<IndexMeta>,
}

/// Metadata for an index.
#[derive(Debug, Clone)]
pub struct IndexMeta {
    pub collection: String,
    pub name: String,
    pub kind: String,
    pub fields: String,
    pub unique: bool,
}

/// Metadata for a view.
#[derive(Debug, Clone)]
pub struct ViewMeta {
    pub schema: String,
    pub name: String,
    pub is_materialized: bool,
}

/// Complete schema snapshot displayed in the Object Explorer sidebar.
#[derive(Debug, Clone, Default)]
pub struct SchemaSnapshot {
    pub schemas: Vec<String>,
    pub collections: Vec<CollectionMeta>,
    pub indexes: Vec<IndexMeta>,
    pub views: Vec<ViewMeta>,
    pub partitions_rows: Vec<Vec<Value>>,
    pub partitions_cols: Vec<Column>,
    pub catalog_metrics: Vec<(String, u64)>,
    pub security_metrics: Vec<(String, u64)>,
    pub is_embedded: bool,
}

/// Tabular report returned by a `system | ...` query.
#[derive(Debug, Clone, Default)]
pub struct ReportTable {
    pub columns: Vec<Column>,
    pub rows: Vec<Vec<Value>>,
}

/// Live engine telemetry snapshot for the Observability Dashboard.
#[derive(Debug, Clone, Default)]
pub struct TelemetrySnapshot {
    pub captured_at: String,
    pub pool_hits: u64,
    pub pool_misses: u64,
    pub resident_pages: u64,
    pub flushed_pages: u64,
    pub wal_last_lsn: u64,
    pub wal_segments: u64,
    pub allocated_pages: u64,
    pub free_pages: u64,
    pub memtable_bytes: u64,
    pub frozen_memtables: u64,
    pub all_metrics: Vec<(String, u64)>,
    pub active_queries: ReportTable,
    pub page_access: ReportTable,
    pub change_streams: ReportTable,
    pub data_streams: ReportTable,
    pub transforms: ReportTable,
    pub pipelines: ReportTable,
    pub stream_jobs: ReportTable,
    pub collations: ReportTable,
}

/// Result of executing a SpydQL statement.
#[derive(Debug, Clone)]
pub struct QueryExecutionResult {
    pub tab_id: u64,
    pub sql: String,
    pub explain_mode: ExplainMode,
    pub columns: Vec<Column>,
    pub rows: Vec<Vec<Value>>,
    pub affected: u64,
    pub message: Option<String>,
    pub elapsed_ms: f64,
}

/// Events sent from the background worker back to the UI thread.
#[derive(Debug)]
pub enum BackendEvent {
    Connected {
        profile: ConnectionProfile,
        is_embedded: bool,
        server_info: String,
    },
    Disconnected,
    ConnectionError(String),
    QueryResult(QueryExecutionResult),
    QueryError {
        tab_id: u64,
        sql: String,
        error: String,
        elapsed_ms: f64,
    },
    SchemaUpdated(Box<SchemaSnapshot>),
    TelemetryUpdated(Box<TelemetrySnapshot>),
    PingResult {
        rtt_ms: f64,
    },
    OperationOk(String),
    OperationError(String),
}

/// Handle held by the UI thread to drive the background worker without blocking.
pub struct BackendHandle {
    tx: Sender<BackendCommand>,
    rx: Receiver<BackendEvent>,
    cancel_token: Arc<parking_lot::Mutex<Option<CancellationToken>>>,
}

impl BackendHandle {
    /// Spawn the background worker thread. Pass `Some(ctx)` from eframe for instant repaints.
    pub fn spawn(repaint_ctx: Option<egui::Context>) -> Self {
        let (cmd_tx, cmd_rx) = mpsc::channel::<BackendCommand>();
        let (evt_tx, evt_rx) = mpsc::channel::<BackendEvent>();
        let cancel_token = Arc::new(parking_lot::Mutex::new(None));
        let worker_cancel = Arc::clone(&cancel_token);

        thread::Builder::new()
            .name("spyd-studio-worker".to_owned())
            .spawn(move || {
                worker_loop(cmd_rx, evt_tx, worker_cancel, repaint_ctx);
            })
            .expect("failed to spawn spyd-studio background worker");

        Self {
            tx: cmd_tx,
            rx: evt_rx,
            cancel_token,
        }
    }

    /// Send a command to the worker.
    pub fn send(&self, cmd: BackendCommand) {
        let _ = self.tx.send(cmd);
    }

    /// Request cooperative cancellation of the currently running embedded query.
    pub fn request_cancel(&self) {
        if let Some(token) = self.cancel_token.lock().as_ref() {
            token.cancel();
        }
    }

    /// Drain all pending events from the worker without blocking.
    pub fn drain_events(&self) -> Vec<BackendEvent> {
        let mut events = Vec::new();
        while let Ok(evt) = self.rx.try_recv() {
            events.push(evt);
        }
        events
    }
}

impl Drop for BackendHandle {
    fn drop(&mut self) {
        let _ = self.tx.send(BackendCommand::Shutdown);
    }
}

enum ActiveConnection {
    Embedded { db: Box<Database>, session: Session },
    Wire(WireClient),
}

type RawQueryParts = (Vec<Column>, Vec<Vec<Value>>, u64, Option<String>);

fn emit(tx: &Sender<BackendEvent>, ctx: &Option<egui::Context>, event: BackendEvent) {
    let _ = tx.send(event);
    if let Some(egui_ctx) = ctx {
        egui_ctx.request_repaint();
    }
}

fn worker_loop(
    cmd_rx: Receiver<BackendCommand>,
    evt_tx: Sender<BackendEvent>,
    cancel_slot: Arc<parking_lot::Mutex<Option<CancellationToken>>>,
    repaint_ctx: Option<egui::Context>,
) {
    let mut active: Option<ActiveConnection> = None;

    while let Ok(cmd) = cmd_rx.recv() {
        match cmd {
            BackendCommand::Shutdown => break,
            BackendCommand::Disconnect => {
                active = None;
                emit(&evt_tx, &repaint_ctx, BackendEvent::Disconnected);
            }
            BackendCommand::Connect(profile) => {
                if let Err(err) = profile.validate() {
                    emit(&evt_tx, &repaint_ctx, BackendEvent::ConnectionError(err));
                    continue;
                }
                match open_connection(&profile) {
                    Ok((conn, info)) => {
                        let is_embedded = matches!(conn, ActiveConnection::Embedded { .. });
                        active = Some(conn);
                        emit(
                            &evt_tx,
                            &repaint_ctx,
                            BackendEvent::Connected {
                                profile,
                                is_embedded,
                                server_info: info,
                            },
                        );
                        // Immediately populate schema and telemetry on connect.
                        if let Some(ref mut c) = active {
                            if let Ok(schema) = introspect_schema(c) {
                                emit(
                                    &evt_tx,
                                    &repaint_ctx,
                                    BackendEvent::SchemaUpdated(Box::new(schema)),
                                );
                            }
                            if let Ok(tel) = collect_telemetry(c) {
                                emit(
                                    &evt_tx,
                                    &repaint_ctx,
                                    BackendEvent::TelemetryUpdated(Box::new(tel)),
                                );
                            }
                        }
                    }
                    Err(err) => {
                        emit(&evt_tx, &repaint_ctx, BackendEvent::ConnectionError(err));
                    }
                }
            }
            BackendCommand::ExecuteQuery {
                tab_id,
                sql,
                parameters,
                explain_mode,
            } => {
                let Some(ref mut conn) = active else {
                    emit(
                        &evt_tx,
                        &repaint_ctx,
                        BackendEvent::QueryError {
                            tab_id,
                            sql,
                            error: "Not connected to any SpydDB instance.".to_owned(),
                            elapsed_ms: 0.0,
                        },
                    );
                    continue;
                };

                let effective_sql = match explain_mode {
                    ExplainMode::None => sql.clone(),
                    ExplainMode::Explain => {
                        if sql.trim_start().to_ascii_lowercase().starts_with("explain") {
                            sql.clone()
                        } else {
                            format!("explain {sql}")
                        }
                    }
                    ExplainMode::ExplainAnalyze => {
                        if sql
                            .trim_start()
                            .to_ascii_lowercase()
                            .starts_with("explain analyze")
                        {
                            sql.clone()
                        } else {
                            format!("explain analyze {sql}")
                        }
                    }
                };

                let start = Instant::now();
                let outcome =
                    execute_on_connection(conn, &effective_sql, &parameters, &cancel_slot);
                let elapsed_ms = start.elapsed().as_secs_f64() * 1_000.0;

                match outcome {
                    Ok((columns, rows, affected, message)) => {
                        emit(
                            &evt_tx,
                            &repaint_ctx,
                            BackendEvent::QueryResult(QueryExecutionResult {
                                tab_id,
                                sql: effective_sql,
                                explain_mode,
                                columns,
                                rows,
                                affected,
                                message,
                                elapsed_ms,
                            }),
                        );
                    }
                    Err(err) => {
                        emit(
                            &evt_tx,
                            &repaint_ctx,
                            BackendEvent::QueryError {
                                tab_id,
                                sql: effective_sql,
                                error: err,
                                elapsed_ms,
                            },
                        );
                    }
                }
            }
            BackendCommand::RefreshSchema => {
                if let Some(ref mut conn) = active {
                    match introspect_schema(conn) {
                        Ok(schema) => {
                            emit(
                                &evt_tx,
                                &repaint_ctx,
                                BackendEvent::SchemaUpdated(Box::new(schema)),
                            );
                        }
                        Err(err) => {
                            emit(&evt_tx, &repaint_ctx, BackendEvent::OperationError(err));
                        }
                    }
                }
            }
            BackendCommand::RefreshTelemetry => {
                if let Some(ref mut conn) = active {
                    match collect_telemetry(conn) {
                        Ok(tel) => {
                            emit(
                                &evt_tx,
                                &repaint_ctx,
                                BackendEvent::TelemetryUpdated(Box::new(tel)),
                            );
                        }
                        Err(err) => {
                            emit(&evt_tx, &repaint_ctx, BackendEvent::OperationError(err));
                        }
                    }
                }
            }
            BackendCommand::Ping => {
                if let Some(ref mut conn) = active {
                    let start = Instant::now();
                    let ok = match conn {
                        ActiveConnection::Embedded { db, .. } => {
                            db.execute("system | stats wal").is_ok()
                        }
                        ActiveConnection::Wire(client) => client.ping().is_ok(),
                    };
                    if ok {
                        emit(
                            &evt_tx,
                            &repaint_ctx,
                            BackendEvent::PingResult {
                                rtt_ms: start.elapsed().as_secs_f64() * 1_000.0,
                            },
                        );
                    }
                }
            }
            BackendCommand::SeedDemoData => {
                if let Some(ref mut conn) = active {
                    match seed_demo_collections(conn) {
                        Ok(msg) => {
                            emit(&evt_tx, &repaint_ctx, BackendEvent::OperationOk(msg));
                            if let Ok(schema) = introspect_schema(conn) {
                                emit(
                                    &evt_tx,
                                    &repaint_ctx,
                                    BackendEvent::SchemaUpdated(Box::new(schema)),
                                );
                            }
                            if let Ok(tel) = collect_telemetry(conn) {
                                emit(
                                    &evt_tx,
                                    &repaint_ctx,
                                    BackendEvent::TelemetryUpdated(Box::new(tel)),
                                );
                            }
                        }
                        Err(err) => {
                            emit(&evt_tx, &repaint_ctx, BackendEvent::OperationError(err));
                        }
                    }
                }
            }
            BackendCommand::Checkpoint => match active.as_ref() {
                Some(ActiveConnection::Embedded { db, .. }) => match db.checkpoint() {
                    Ok(()) => emit(
                        &evt_tx,
                        &repaint_ctx,
                        BackendEvent::OperationOk("Checkpoint completed durably.".to_owned()),
                    ),
                    Err(err) => emit(
                        &evt_tx,
                        &repaint_ctx,
                        BackendEvent::OperationError(format!("Checkpoint failed: {err}")),
                    ),
                },
                Some(ActiveConnection::Wire(_)) => emit(
                    &evt_tx,
                    &repaint_ctx,
                    BackendEvent::OperationError(
                        "Direct checkpoint is available on Embedded connections.".to_owned(),
                    ),
                ),
                None => {}
            },
            BackendCommand::BackupTo(dest) => match active.as_ref() {
                Some(ActiveConnection::Embedded { db, .. }) => match db.backup_to(&dest) {
                    Ok(()) => emit(
                        &evt_tx,
                        &repaint_ctx,
                        BackendEvent::OperationOk(format!(
                            "Online backup written to {}",
                            dest.display()
                        )),
                    ),
                    Err(err) => emit(
                        &evt_tx,
                        &repaint_ctx,
                        BackendEvent::OperationError(format!("Backup failed: {err}")),
                    ),
                },
                Some(ActiveConnection::Wire(_)) => emit(
                    &evt_tx,
                    &repaint_ctx,
                    BackendEvent::OperationError(
                        "Online backup_to is available on Embedded connections.".to_owned(),
                    ),
                ),
                None => {}
            },
        }
    }
}

fn open_connection(profile: &ConnectionProfile) -> Result<(ActiveConnection, String), String> {
    match &profile.target {
        ConnectionTarget::Embedded {
            data_dir,
            read_only,
            encryption_key_path,
        } => {
            if !*read_only {
                std::fs::create_dir_all(data_dir)
                    .map_err(|err| format!("Cannot create data directory: {err}"))?;
            }
            let mut config = SpydConfig::default();
            config.storage.data_dir = data_dir.clone();
            config.storage.read_only = *read_only;
            config.storage.encryption_key_path = encryption_key_path.clone();

            let db = Database::open(&config)
                .map_err(|err| format!("Failed to open embedded store: {err}"))?;
            let info = format!(
                "Embedded SpydDB v{} ({})",
                env!("CARGO_PKG_VERSION"),
                if *read_only {
                    "read-only"
                } else {
                    "read-write"
                }
            );
            Ok((
                ActiveConnection::Embedded {
                    db: Box::new(db),
                    session: Session::system(),
                },
                info,
            ))
        }
        ConnectionTarget::SpydWire {
            host,
            port,
            auth,
            tls_ca_path,
            tls_server_name,
            timeout_secs,
        } => {
            let client = WireClient::connect(
                host,
                *port,
                auth,
                tls_ca_path.as_deref(),
                tls_server_name.as_deref(),
                Duration::from_secs((*timeout_secs).max(1)),
            )?;
            let tls_tag = if tls_ca_path.is_some() { "TLS" } else { "TCP" };
            let info = format!("SpydWire ({tls_tag}) {host}:{port} as {}", client.user);
            Ok((ActiveConnection::Wire(client), info))
        }
    }
}

fn execute_on_connection(
    conn: &mut ActiveConnection,
    sql: &str,
    parameters: &[Value],
    cancel_slot: &Arc<parking_lot::Mutex<Option<CancellationToken>>>,
) -> Result<RawQueryParts, String> {
    match conn {
        ActiveConnection::Embedded { db, session } => {
            let token = CancellationToken::new();
            *cancel_slot.lock() = Some(token.clone());
            let result = db.execute_with_as_cancellable(session, sql, parameters, &token);
            *cancel_slot.lock() = None;
            let res = result.map_err(|err| err.to_string())?;
            Ok(query_result_to_parts(res))
        }
        ActiveConnection::Wire(client) => client.query(sql, parameters),
    }
}

fn query_result_to_parts(res: QueryResult) -> (Vec<Column>, Vec<Vec<Value>>, u64, Option<String>) {
    let columns = res
        .columns
        .into_iter()
        .map(|c| Column {
            name: c.name,
            data_type: format!("{:?}", c.data_type),
        })
        .collect();
    (columns, res.rows, res.affected, res.message)
}

/// Build a full schema snapshot from either the embedded Catalog or remote `system | stats`.
fn introspect_schema(conn: &mut ActiveConnection) -> Result<SchemaSnapshot, String> {
    match conn {
        ActiveConnection::Embedded { db, .. } => {
            let catalog = db.catalog();
            let mut schemas: Vec<String> = catalog.schemas().map(str::to_owned).collect();
            schemas.sort();
            if schemas.is_empty() {
                schemas.push("public".to_owned());
            }

            let mut collections = Vec::new();
            let mut all_indexes = Vec::new();
            for col in catalog.collections() {
                let mut fields = Vec::new();
                for f in col.live_fields() {
                    fields.push(FieldMeta {
                        name: f.name.clone(),
                        data_type: f.data_type.to_string(),
                        is_primary: col.primary_key.contains(&f.id),
                        nullable: f.nullable,
                        encrypted: f.encrypted,
                        auto_increment: f.auto_increment,
                    });
                }
                let mut col_indexes = Vec::new();
                for idx in &col.indexes {
                    let field_list = idx
                        .fields
                        .iter()
                        .filter_map(|id| col.field_by_id(*id))
                        .map(|f| f.name.as_str())
                        .collect::<Vec<_>>()
                        .join(", ");
                    let kind = match idx.kind {
                        IndexKind::BTree => "btree".to_owned(),
                        other => other.as_str().to_owned(),
                    };
                    let meta = IndexMeta {
                        collection: col.name.clone(),
                        name: idx.name.clone(),
                        kind,
                        fields: field_list,
                        unique: idx.unique,
                    };
                    all_indexes.push(meta.clone());
                    col_indexes.push(meta);
                }
                collections.push(CollectionMeta {
                    schema: col.schema.clone(),
                    name: col.name.clone(),
                    field_count: fields.len() as u64,
                    index_count: col_indexes.len() as u64,
                    is_columnar: col.uses_column_store(),
                    fields,
                    indexes: col_indexes,
                });
            }
            collections.sort_by(|a, b| a.schema.cmp(&b.schema).then_with(|| a.name.cmp(&b.name)));

            let mut views: Vec<ViewMeta> = catalog
                .views()
                .map(|v| ViewMeta {
                    schema: v.schema.clone(),
                    name: v.name.clone(),
                    is_materialized: false,
                })
                .collect();
            views.sort_by(|a, b| a.name.cmp(&b.name));

            let catalog_metrics = run_metric_pairs(conn, "system | stats catalog");
            let security_metrics = run_metric_pairs(conn, "system | stats security");
            let partitions = run_report_table(conn, "system | stats partitions");

            Ok(SchemaSnapshot {
                schemas,
                collections,
                indexes: all_indexes,
                views,
                partitions_rows: partitions.rows,
                partitions_cols: partitions.columns,
                catalog_metrics,
                security_metrics,
                is_embedded: true,
            })
        }
        ActiveConnection::Wire(_) => {
            let col_table = run_report_table(conn, "system | stats collections");
            let idx_table = run_report_table(conn, "system | stats indexes");
            let partitions = run_report_table(conn, "system | stats partitions");
            let catalog_metrics = run_metric_pairs(conn, "system | stats catalog");
            let security_metrics = run_metric_pairs(conn, "system | stats security");

            let mut indexes = Vec::new();
            for row in &idx_table.rows {
                if row.len() >= 4 {
                    indexes.push(IndexMeta {
                        collection: value_as_string(&row[0]),
                        name: value_as_string(&row[1]),
                        kind: value_as_string(&row[2]),
                        fields: value_as_string(&row[3]),
                        unique: row
                            .get(4)
                            .map(|v| matches!(v, Value::Bool(true)))
                            .unwrap_or(false),
                    });
                }
            }

            let mut collections = Vec::new();
            for row in &col_table.rows {
                if row.len() >= 3 {
                    let name = value_as_string(&row[0]);
                    let col_indexes: Vec<IndexMeta> = indexes
                        .iter()
                        .filter(|i| i.collection == name)
                        .cloned()
                        .collect();
                    collections.push(CollectionMeta {
                        schema: "public".to_owned(),
                        name,
                        field_count: value_as_u64(&row[1]),
                        index_count: value_as_u64(&row[2]),
                        is_columnar: false,
                        fields: Vec::new(),
                        indexes: col_indexes,
                    });
                }
            }

            Ok(SchemaSnapshot {
                schemas: vec!["public".to_owned()],
                collections,
                indexes,
                views: Vec::new(),
                partitions_rows: partitions.rows,
                partitions_cols: partitions.columns,
                catalog_metrics,
                security_metrics,
                is_embedded: false,
            })
        }
    }
}

/// Collect live telemetry across all SpydDB `system | ...` reports.
fn collect_telemetry(conn: &mut ActiveConnection) -> Result<TelemetrySnapshot, String> {
    let bp = metric_map(&run_metric_pairs(conn, "system | stats buffer_pool"));
    let wal = metric_map(&run_metric_pairs(conn, "system | stats wal"));
    let storage = metric_map(&run_metric_pairs(conn, "system | stats storage"));
    let all_metrics = run_metric_pairs(conn, "system | stats all");

    Ok(TelemetrySnapshot {
        captured_at: chrono::Utc::now().format("%H:%M:%S UTC").to_string(),
        pool_hits: *bp.get("hits").unwrap_or(&0),
        pool_misses: *bp.get("misses").unwrap_or(&0),
        resident_pages: *bp.get("resident_pages").unwrap_or(&0),
        flushed_pages: *bp.get("flushed_pages").unwrap_or(&0),
        wal_last_lsn: *wal.get("last_lsn").unwrap_or(&0),
        wal_segments: *wal.get("segments").unwrap_or(&0),
        allocated_pages: *storage.get("allocated_pages").unwrap_or(&0),
        free_pages: *storage.get("free_pages").unwrap_or(&0),
        memtable_bytes: *storage.get("memtable_bytes").unwrap_or(&0),
        frozen_memtables: *storage.get("frozen_memtables").unwrap_or(&0),
        all_metrics,
        active_queries: run_report_table(conn, "system | queries active"),
        page_access: run_report_table(conn, "system | stats access"),
        change_streams: run_report_table(conn, "system | stats change_streams"),
        data_streams: run_report_table(conn, "system | stats ilm"),
        transforms: run_report_table(conn, "system | stats transforms"),
        pipelines: run_report_table(conn, "system | stats pipelines"),
        stream_jobs: run_report_table(conn, "system | stats stream_jobs"),
        collations: run_report_table(conn, "system | stats collations"),
    })
}

fn run_report_table(conn: &mut ActiveConnection, sql: &str) -> ReportTable {
    let dummy_cancel = Arc::new(parking_lot::Mutex::new(None));
    match execute_on_connection(conn, sql, &[], &dummy_cancel) {
        Ok((columns, rows, _, _)) => ReportTable { columns, rows },
        Err(_) => ReportTable::default(),
    }
}

fn run_metric_pairs(conn: &mut ActiveConnection, sql: &str) -> Vec<(String, u64)> {
    let table = run_report_table(conn, sql);
    table
        .rows
        .into_iter()
        .filter_map(|row| {
            if row.len() >= 2 {
                Some((value_as_string(&row[0]), value_as_u64(&row[1])))
            } else {
                None
            }
        })
        .collect()
}

fn metric_map(pairs: &[(String, u64)]) -> HashMap<String, u64> {
    pairs.iter().cloned().collect()
}

fn value_as_string(v: &Value) -> String {
    match v {
        Value::Text(s) | Value::String(s) => s.to_string(),
        other => other.to_string(),
    }
}

fn value_as_u64(v: &Value) -> u64 {
    match v {
        Value::U64(n) => *n,
        Value::U32(n) => u64::from(*n),
        Value::I64(n) => (*n).max(0) as u64,
        _ => 0,
    }
}

/// Seed a rich multi-model demonstration dataset showcasing SpydDB's capabilities.
fn seed_demo_collections(conn: &mut ActiveConnection) -> Result<String, String> {
    let statements: &[(&str, Vec<Value>)] = &[
        // 1. Relational collection with secondary index & decimal
        (
            "create collection customers { id: u64 primary, name: string(80) not_null, tier: string(24), balance: decimal(12, 2), active: bool, index idx_tier on (tier) }",
            vec![],
        ),
        (
            "customers | upsert on id [{ id: 1, name: \"Ada Lovelace\", tier: \"enterprise\", balance: 18450.75, active: true }, { id: 2, name: \"Grace Hopper\", tier: \"enterprise\", balance: 24900.00, active: true }, { id: 3, name: \"Alan Turing\", tier: \"pro\", balance: 4210.50, active: true }, { id: 4, name: \"Margaret Hamilton\", tier: \"enterprise\", balance: 31200.25, active: true }, { id: 5, name: \"Ken Thompson\", tier: \"starter\", balance: 640.00, active: false }]",
            vec![],
        ),
        // 2. Columnar analytics collection
        (
            "create collection telemetry_events { id: u64 primary, region: string(32), service: string(32), latency_ms: f64, status_code: u16, store column for (id, region, service, latency_ms, status_code) }",
            vec![],
        ),
        (
            "telemetry_events | upsert on id [{ id: 1, region: \"us-east\", service: \"ingest\", latency_ms: 4.2, status_code: 200 }, { id: 2, region: \"us-east\", service: \"query\", latency_ms: 11.8, status_code: 200 }, { id: 3, region: \"eu-west\", service: \"ingest\", latency_ms: 6.5, status_code: 200 }, { id: 4, region: \"eu-west\", service: \"query\", latency_ms: 48.1, status_code: 503 }, { id: 5, region: \"ap-south\", service: \"vector\", latency_ms: 9.4, status_code: 200 }, { id: 6, region: \"us-west\", service: \"vector\", latency_ms: 7.1, status_code: 200 }]",
            vec![],
        ),
        // 3. Schemaless JSON document collection
        (
            "create collection articles { id: u64 primary, title: text not_null, schemaless }",
            vec![],
        ),
        (
            "articles | upsert on id [{ id: 1, title: \"Inside SpydDB Storage\", author: \"Systems Team\", stars: 5 }, { id: 2, title: \"Vector & Geo Indexing\", author: \"Search Team\", stars: 5 }]",
            vec![],
        ),
        // 4. Multi-model Vector + GeoPoint collection
        (
            "create collection datacenters { id: u64 primary, code: string(16) not_null, location: geo_point, profile: vector(4) }",
            vec![],
        ),
        (
            "datacenters | upsert on id { id: 1, code: \"iad-01\", location: $1, profile: $2 }",
            vec![
                Value::GeoPoint {
                    lat: 39.0438,
                    lng: -77.4874,
                },
                Value::Vector(Arc::from(vec![0.92_f32, 0.14, 0.78, 0.35])),
            ],
        ),
        (
            "datacenters | upsert on id { id: 2, code: \"fra-01\", location: $1, profile: $2 }",
            vec![
                Value::GeoPoint {
                    lat: 50.1109,
                    lng: 8.6821,
                },
                Value::Vector(Arc::from(vec![0.85_f32, 0.42, 0.61, 0.50])),
            ],
        ),
        (
            "datacenters | upsert on id { id: 3, code: \"sin-01\", location: $1, profile: $2 }",
            vec![
                Value::GeoPoint {
                    lat: 1.3521,
                    lng: 103.8198,
                },
                Value::Vector(Arc::from(vec![0.71_f32, 0.88, 0.33, 0.91])),
            ],
        ),
    ];

    let dummy_cancel = Arc::new(parking_lot::Mutex::new(None));
    let mut executed = 0usize;
    for (stmt, params) in statements {
        match execute_on_connection(conn, stmt, params, &dummy_cancel) {
            Ok(_) => executed += 1,
            Err(err)
                if err.to_ascii_lowercase().contains("already exists")
                    || err.to_ascii_lowercase().contains("exists already") =>
            {
                // Idempotent re-seeding
            }
            Err(err) => return Err(format!("Seed step failed: {err}")),
        }
    }
    Ok(format!(
        "Demo workspace ready ({executed} statements applied: customers, telemetry_events, articles, datacenters)."
    ))
}

// ============================================================================
// SpydWire TCP / TLS Client (supports Token + Password auth, Ping, Query)
// ============================================================================

enum WireTransport {
    Plain(BufReader<TcpStream>, TcpStream),
    Tls(Box<StreamOwned<ClientConnection, TcpStream>>),
}

impl WireTransport {
    fn write_frame(&mut self, body: &[u8]) -> Result<(), String> {
        match self {
            WireTransport::Plain(_, writer) => {
                spyd_wire::write_frame(writer, body).map_err(|e| e.to_string())?;
                writer.flush().map_err(|e| e.to_string())
            }
            WireTransport::Tls(stream) => {
                spyd_wire::write_frame(stream, body).map_err(|e| e.to_string())?;
                stream.flush().map_err(|e| e.to_string())
            }
        }
    }

    fn read_frame(&mut self, max_bytes: usize) -> Result<Vec<u8>, String> {
        match self {
            WireTransport::Plain(reader, _) => {
                spyd_wire::read_frame(reader, max_bytes).map_err(|e| e.to_string())
            }
            WireTransport::Tls(stream) => {
                spyd_wire::read_frame(stream, max_bytes).map_err(|e| e.to_string())
            }
        }
    }
}

struct WireClient {
    transport: WireTransport,
    next_id: AtomicU64,
    user: String,
}

impl WireClient {
    fn connect(
        host: &str,
        port: u16,
        auth: &WireAuth,
        ca_path: Option<&Path>,
        server_name: Option<&str>,
        timeout: Duration,
    ) -> Result<Self, String> {
        let addr_str = format!("{host}:{port}");
        let sock_addr = addr_str
            .to_socket_addrs()
            .map_err(|e| format!("Cannot resolve `{addr_str}`: {e}"))?
            .next()
            .ok_or_else(|| format!("`{addr_str}` resolved to no address"))?;

        let stream = TcpStream::connect_timeout(&sock_addr, timeout)
            .map_err(|e| format!("Cannot connect to {addr_str}: {e}"))?;
        let _ = stream.set_nodelay(true);
        let _ = stream.set_read_timeout(Some(timeout));
        let _ = stream.set_write_timeout(Some(timeout));

        let transport = if let Some(ca) = ca_path {
            let name = server_name
                .ok_or_else(|| "TLS requires server_name".to_owned())?
                .to_owned();
            let mut roots = RootCertStore::empty();
            let certs = rustls_pki_types::CertificateDer::pem_file_iter(ca)
                .map_err(|e| format!("Cannot read CA file `{}`: {e}", ca.display()))?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| format!("Invalid PEM certificate: {e}"))?;
            let (added, _) = roots.add_parsable_certificates(certs);
            if added == 0 {
                return Err("CA file contained no valid certificates.".to_owned());
            }
            let config = ClientConfig::builder()
                .with_root_certificates(roots)
                .with_no_client_auth();
            let sni =
                ServerName::try_from(name).map_err(|_| "Invalid TLS server_name".to_owned())?;
            let conn = ClientConnection::new(Arc::new(config), sni)
                .map_err(|e| format!("TLS handshake init failed: {e}"))?;
            WireTransport::Tls(Box::new(StreamOwned::new(conn, stream)))
        } else {
            let reader = BufReader::new(stream.try_clone().map_err(|e| e.to_string())?);
            WireTransport::Plain(reader, stream)
        };

        let mut client = Self {
            transport,
            next_id: AtomicU64::new(1),
            user: String::new(),
        };

        let auth_req = match auth {
            WireAuth::Token { token } => Request::Authenticate {
                token: resolve_secret(token)?,
            },
            WireAuth::Password { user, password } => Request::AuthenticatePassword {
                user: user.clone(),
                password: resolve_secret(password)?,
            },
        };

        match client.exchange(&auth_req)? {
            Response::Authenticated { user } | Response::ScramAuthenticated { user, .. } => {
                client.user = user;
                Ok(client)
            }
            Response::Error { message, .. } => Err(format!("Authentication refused: {message}")),
            other => Err(format!("Unexpected auth response: {other:?}")),
        }
    }

    fn exchange(&mut self, request: &Request) -> Result<Response, String> {
        let body = serde_json::to_vec(request).map_err(|e| format!("Encode error: {e}"))?;
        self.transport.write_frame(&body)?;
        let frame = self.transport.read_frame(DEFAULT_MAX_FRAME_BYTES)?;
        spyd_wire::decode_response(&frame).map_err(|e| format!("Decode error: {e}"))
    }

    fn ping(&mut self) -> Result<(), String> {
        match self.exchange(&Request::Ping)? {
            Response::Pong => Ok(()),
            Response::Error { message, .. } => Err(message),
            other => Err(format!("Unexpected ping response: {other:?}")),
        }
    }

    fn query(&mut self, sql: &str, parameters: &[Value]) -> Result<RawQueryParts, String> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let req = Request::Query {
            id,
            sql: sql.to_owned(),
            parameters: parameters.to_vec(),
        };
        match self.exchange(&req)? {
            Response::Result {
                columns,
                rows,
                affected,
                message,
                ..
            } => Ok((columns, rows, affected, message)),
            Response::Error { message, .. } => Err(message),
            other => Err(format!("Unexpected query response: {other:?}")),
        }
    }
}
