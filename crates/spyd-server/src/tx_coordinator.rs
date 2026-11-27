//! Replicated durable two-phase commit (2PC) coordinator across cluster nodes
//! and shards (`[SHARD_NAMESPACE, 0x06, tx_id_be_8]`).

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::{Map as JsonMap, Value as JsonValue, json};
use spyd_core::{SpydError, SpydResult};
use spyd_query::Database;
use spyd_query::database::{CommitOutcome, PrepareOutcome};
use spyd_query::distributed::IntentOrigin;
use spyd_query::security::Session;
use spyd_query::sharding::{NodeStatus, SHARD_NAMESPACE, ShardCatalog, normalize_collection_name};

use crate::cluster::{
    CollectionMeta, ensure_valid_ident, format_upsert_or_insert_query, load_catalog,
    require_cluster_admin,
};
use crate::http::{HttpContext, HttpRequest, HttpResponse, error_response, is_json};
use crate::replication_api::ensure_not_fenced;

const TX_LOG_SUBNS: u8 = 0x06;
const TX_LOG_MAGIC: &[u8; 8] = b"SPYDTX01";
const TX_COUNTER_SUBNS: u8 = 0x07;

fn now_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_micros() as i64)
}

fn tx_log_prefix() -> Vec<u8> {
    vec![SHARD_NAMESPACE, TX_LOG_SUBNS]
}

fn tx_log_end() -> Vec<u8> {
    vec![SHARD_NAMESPACE, TX_LOG_SUBNS + 1]
}

fn tx_log_key(tx_id: u64) -> Vec<u8> {
    let mut key = Vec::with_capacity(10);
    key.push(SHARD_NAMESPACE);
    key.push(TX_LOG_SUBNS);
    key.extend_from_slice(&tx_id.to_be_bytes());
    key
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum CoordinatorTxState {
    Preparing,
    Committed,
    Aborted,
    Completed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct IntentCollectionEntry {
    #[serde(default)]
    pub collection: String,
    #[serde(default)]
    pub rows: Vec<JsonMap<String, JsonValue>>,
    #[serde(default)]
    pub pk_cols: Vec<String>,
    #[serde(default)]
    pub field_types: HashMap<String, String>,
    #[serde(default)]
    pub ddl: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct TxParticipantOp {
    pub node_id: String,
    pub entries: Vec<IntentCollectionEntry>,
    #[serde(default)]
    pub shard_ids: Vec<u32>,
    #[serde(default)]
    pub prepared: bool,
    #[serde(default)]
    pub applied: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct CoordinatorTxRecord {
    pub tx_id: u64,
    pub state: CoordinatorTxState,
    pub participants: Vec<TxParticipantOp>,
    pub created_us: i64,
    pub updated_us: i64,
    #[serde(default)]
    pub decision_epoch: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub abort_reason: Option<String>,
}

fn encode_tx_record(rec: &CoordinatorTxRecord) -> SpydResult<Vec<u8>> {
    let payload = serde_json::to_vec(rec)
        .map_err(|e| SpydError::Internal(format!("serialize coordinator tx failed: {e}")))?;
    let crc = crc32c::crc32c(&payload);
    let mut out = Vec::with_capacity(12 + payload.len());
    out.extend_from_slice(TX_LOG_MAGIC);
    out.extend_from_slice(&crc.to_be_bytes());
    out.extend_from_slice(&payload);
    Ok(out)
}

fn decode_tx_record(raw: &[u8]) -> SpydResult<CoordinatorTxRecord> {
    if raw.len() < 12 || &raw[..8] != TX_LOG_MAGIC {
        return Err(SpydError::Corruption(
            "invalid coordinator transaction log magic".to_owned(),
        ));
    }
    let crc = u32::from_be_bytes(raw[8..12].try_into().unwrap());
    let payload = &raw[12..];
    if crc32c::crc32c(payload) != crc {
        return Err(SpydError::Corruption(
            "coordinator transaction log CRC32C mismatch".to_owned(),
        ));
    }
    serde_json::from_slice(payload)
        .map_err(|e| SpydError::Corruption(format!("invalid coordinator tx JSON: {e}")))
}

fn save_tx_record(database: &Database, rec: &CoordinatorTxRecord) -> SpydResult<()> {
    let bytes = encode_tx_record(rec)?;
    database.engine().put(&tx_log_key(rec.tx_id), &bytes)
}

fn load_tx_record(database: &Database, tx_id: u64) -> SpydResult<Option<CoordinatorTxRecord>> {
    let Some(raw) = database.engine().get(&tx_log_key(tx_id))? else {
        return Ok(None);
    };
    decode_tx_record(&raw).map(Some)
}

fn scan_tx_records(database: &Database) -> SpydResult<Vec<CoordinatorTxRecord>> {
    let prefix = tx_log_prefix();
    let end = tx_log_end();
    let mut next = Some(prefix);
    let mut out = Vec::new();
    while let Some(start) = next {
        let batch = database.engine().scan_batch(&start, Some(&end), 128)?;
        next = batch.resume;
        for (_, val) in batch.entries {
            out.push(decode_tx_record(&val)?);
        }
    }
    Ok(out)
}

#[derive(Deserialize)]
pub(crate) struct TxOpInput {
    #[serde(default)]
    pub collection: String,
    #[serde(default)]
    pub rows: Vec<JsonMap<String, JsonValue>>,
    #[serde(default)]
    pub ddl: Vec<String>,
    #[serde(default)]
    pub node_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DistributedTxRequest {
    #[serde(default)]
    pub collection: Option<String>,
    #[serde(default)]
    pub rows: Vec<JsonMap<String, JsonValue>>,
    #[serde(default)]
    pub ddl: Vec<String>,
    #[serde(default)]
    pub operations: Vec<TxOpInput>,
    /// Test-only fault point: stop after the commit decision is durable and
    /// replicated, before phase two. It exists only in builds with the
    /// `fault-injection` feature; a production build rejects the field.
    #[cfg(feature = "fault-injection")]
    #[serde(default)]
    pub simulate_crash_after_decision: bool,
    /// Test-only fault point: stop after every participant prepared, before
    /// the decision is written, leaving the transaction for recovery.
    #[cfg(feature = "fault-injection")]
    #[serde(default)]
    pub simulate_crash_before_decision: bool,
}

/// Fault points a test build may arm for one distributed transaction.
///
/// In a build without the `fault-injection` feature this type carries no state
/// and every point reports `false`, so the branches compile away.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct FaultPlan {
    #[cfg(feature = "fault-injection")]
    crash_after_decision: bool,
    #[cfg(feature = "fault-injection")]
    crash_before_decision: bool,
}

impl FaultPlan {
    /// Whether the coordinator stops after its decision is durable.
    fn crash_after_decision(self) -> bool {
        #[cfg(feature = "fault-injection")]
        {
            self.crash_after_decision
        }
        #[cfg(not(feature = "fault-injection"))]
        {
            false
        }
    }

    /// Whether the coordinator stops before it writes a decision.
    fn crash_before_decision(self) -> bool {
        #[cfg(feature = "fault-injection")]
        {
            self.crash_before_decision
        }
        #[cfg(not(feature = "fault-injection"))]
        {
            false
        }
    }

    fn from_request(input: &DistributedTxRequest) -> FaultPlan {
        #[cfg(feature = "fault-injection")]
        {
            FaultPlan {
                crash_after_decision: input.simulate_crash_after_decision,
                crash_before_decision: input.simulate_crash_before_decision,
            }
        }
        #[cfg(not(feature = "fault-injection"))]
        {
            let _ = input;
            FaultPlan::default()
        }
    }
}

#[derive(Serialize, Deserialize)]
struct ParticipantPrepareInput {
    tx_id: u64,
    entries: Vec<IntentCollectionEntry>,
}

#[derive(Serialize, Deserialize)]
struct ParticipantDecisionInput {
    tx_id: u64,
    participants: Vec<String>,
    #[serde(default)]
    reason: Option<String>,
}

#[derive(Deserialize, Default)]
struct RecoverTxInput {
    #[serde(default)]
    tx_id: Option<u64>,
}

fn call_participant(
    catalog: &ShardCatalog,
    node_id: &str,
    database: &Arc<Database>,
    session: &Session,
    endpoint: &str,
    payload: &JsonValue,
) -> std::result::Result<JsonValue, (u16, String)> {
    if node_id == catalog.local_node_id {
        let resp = match endpoint {
            "/v1/cluster/tx/prepare" => {
                let input: ParticipantPrepareInput =
                    serde_json::from_value(payload.clone()).map_err(|e| (400u16, e.to_string()))?;
                local_tx_prepare(input, session, database, "tx-local")
            }
            "/v1/cluster/tx/commit" => {
                let input: ParticipantDecisionInput =
                    serde_json::from_value(payload.clone()).map_err(|e| (400u16, e.to_string()))?;
                local_tx_commit(input, database, "tx-local")
            }
            "/v1/cluster/tx/abort" => {
                let input: ParticipantDecisionInput =
                    serde_json::from_value(payload.clone()).map_err(|e| (400u16, e.to_string()))?;
                local_tx_abort(input, database, "tx-local")
            }
            "/v1/cluster/tx/forget" => {
                let input: ParticipantDecisionInput =
                    serde_json::from_value(payload.clone()).map_err(|e| (400u16, e.to_string()))?;
                local_tx_forget(input, database, "tx-local")
            }
            _ => {
                return Err((500, format!("unsupported local tx endpoint `{endpoint}`")));
            }
        };
        if resp.status >= 400 {
            let msg = String::from_utf8_lossy(&resp.body).into_owned();
            return Err((resp.status, msg));
        }
        return Ok(serde_json::from_slice(&resp.body).unwrap_or(JsonValue::Null));
    }

    let node = catalog
        .nodes
        .get(node_id)
        .ok_or_else(|| (404u16, format!("unknown cluster node `{node_id}`")))?;
    if node.status == NodeStatus::Unreachable {
        return Err((503u16, format!("cluster node `{node_id}` is unreachable")));
    }
    let url = format!("{}{}", node.http_url.trim_end_matches('/'), endpoint);
    let body = serde_json::to_vec(payload).unwrap_or_default();
    // A participant is reached with the node's own service credential, never
    // with the token of whoever asked: a client's credential must not travel
    // to other servers, and the recovery worker has no client at all.
    let tok = node.auth_token.as_deref().ok_or_else(|| {
        (
            412u16,
            format!("cluster node `{node_id}` has no service credential (`auth_token`) configured"),
        )
    })?;
    let auth_hdr = format!("Bearer {tok}");
    let headers = [
        ("Content-Type", "application/json"),
        ("Authorization", auth_hdr.as_str()),
    ];
    let resp = crate::cluster::send_to_node(node, "POST", endpoint, &headers, Some(&body))
        .map_err(|e| (502u16, format!("tx RPC to `{url}` failed: {e}")))?;
    if resp.status >= 400 {
        let msg = String::from_utf8_lossy(&resp.body).into_owned();
        return Err((
            resp.status,
            format!(
                "tx participant `{node_id}` ({endpoint}) error {}: {msg}",
                resp.status
            ),
        ));
    }
    Ok(serde_json::from_slice(&resp.body).unwrap_or(JsonValue::Null))
}

/// The key of the coordinator's durable transaction-id counter.
fn tx_counter_key() -> Vec<u8> {
    vec![SHARD_NAMESPACE, TX_COUNTER_SUBNS]
}

/// Whether the coordinator log may move from `from` to `to`.
///
/// A decision is written once: a record leaves `Preparing` for exactly one of
/// `Committed` or `Aborted`, and only a decided record becomes `Completed`.
fn transition_allowed(from: Option<CoordinatorTxState>, to: CoordinatorTxState) -> bool {
    use CoordinatorTxState::{Aborted, Committed, Completed, Preparing};
    matches!(
        (from, to),
        (None, Preparing)
            | (Some(Preparing), Preparing | Committed | Aborted)
            | (Some(Committed), Committed | Completed)
            | (Some(Aborted), Aborted | Completed)
            | (Some(Completed), Completed)
    )
}

/// Why a log transition was refused.
pub(crate) enum TxLogError {
    /// The record already holds a different, final decision.
    Decided(CoordinatorTxRecord),
    /// The log could not be read or written (including "not the leader").
    Storage(SpydError),
}

/// Run `f` on the current record and store what it returns, as one
/// linearizable step.
///
/// On a replicated coordinator the step starts with a quorum read barrier and
/// writes inside the leadership term that barrier confirmed, so a node that
/// lost and regained leadership in between cannot overwrite a decision made
/// meanwhile. `tx_lock` orders concurrent steps on this node. A transition the
/// log forbids returns [`TxLogError::Decided`] with the stored record.
pub(crate) fn update_tx_record(
    database: &Database,
    tx_lock: &parking_lot::Mutex<()>,
    tx_id: u64,
    f: impl FnOnce(Option<CoordinatorTxRecord>) -> Option<CoordinatorTxRecord>,
) -> std::result::Result<CoordinatorTxRecord, TxLogError> {
    let _g = tx_lock.lock();
    let engine = database.engine();
    let term = engine
        .replication_read_barrier()
        .map_err(TxLogError::Storage)?;
    let _scope = (term > 0).then(|| engine.replication_term_scope(term));
    let current = load_tx_record(database, tx_id).map_err(TxLogError::Storage)?;
    let previous_state = current.as_ref().map(|rec| rec.state);
    let Some(mut next) = f(current.clone()) else {
        return current.ok_or_else(|| {
            TxLogError::Storage(SpydError::InvalidArgument(format!(
                "distributed transaction {tx_id} is not in the coordinator log"
            )))
        });
    };
    if !transition_allowed(previous_state, next.state) {
        return Err(TxLogError::Decided(
            current.expect("a refused transition has a stored record"),
        ));
    }
    next.updated_us = now_micros();
    save_tx_record(database, &next).map_err(TxLogError::Storage)?;
    Ok(next)
}

/// Allocate a transaction identifier from a durable, replicated counter.
fn allocate_tx_id(database: &Database, tx_lock: &parking_lot::Mutex<()>) -> SpydResult<u64> {
    let _g = tx_lock.lock();
    let engine = database.engine();
    let term = engine.replication_read_barrier()?;
    let _scope = (term > 0).then(|| engine.replication_term_scope(term));
    let current = match engine.get(&tx_counter_key())? {
        Some(raw) if raw.len() == 8 => {
            u64::from_be_bytes(raw.as_slice().try_into().expect("eight bytes"))
        }
        Some(_) => {
            return Err(SpydError::Corruption(
                "the coordinator transaction counter is damaged".to_owned(),
            ));
        }
        None => 0,
    };
    let next = current.checked_add(1).ok_or_else(|| {
        SpydError::Internal("the coordinator transaction counter is exhausted".to_owned())
    })?;
    engine.put(&tx_counter_key(), &next.to_be_bytes())?;
    Ok(next)
}

type NodeBatchMap = BTreeMap<
    String,
    (
        BTreeMap<String, Vec<JsonMap<String, JsonValue>>>,
        Vec<u32>,
        Vec<String>,
    ),
>;

pub(crate) struct DistributedTxEnv<'a> {
    pub catalog: &'a ShardCatalog,
    pub context: &'a HttpContext,
    pub database: &'a Arc<Database>,
    pub session: &'a Session,
    pub request_id: &'a str,
}

pub(crate) fn execute_distributed_tx(
    env: DistributedTxEnv<'_>,
    ops: Vec<TxOpInput>,
    faults: FaultPlan,
) -> HttpResponse {
    execute_distributed_tx_with_ddl(env, ops, Vec::new(), faults)
}

pub(crate) fn execute_distributed_tx_with_ddl(
    env: DistributedTxEnv<'_>,
    ops: Vec<TxOpInput>,
    top_level_ddl: Vec<String>,
    faults: FaultPlan,
) -> HttpResponse {
    let catalog = env.catalog;
    let context = env.context;
    let database = env.database;
    let session = env.session;
    let request_id = env.request_id;
    if ops.is_empty() && top_level_ddl.is_empty() {
        return error_response(
            400,
            "empty_tx",
            "distributed transaction has no operations",
            Some(request_id),
            None,
        );
    }

    // Group writes and per-node DDL by participant node_id.
    let mut per_node: NodeBatchMap = BTreeMap::new();

    for op in ops {
        let mut norm = String::new();
        if !op.collection.is_empty() {
            if let Err((code, msg)) = ensure_valid_ident(&op.collection, "collection") {
                return error_response(code, "invalid_collection", &msg, Some(request_id), None);
            }
            norm = normalize_collection_name(&op.collection);
        }
        if let Some(explicit_node) = op.node_id {
            let entry = per_node.entry(explicit_node).or_default();
            entry.2.extend(op.ddl);
            if !norm.is_empty() && !op.rows.is_empty() {
                entry.0.entry(norm).or_default().extend(op.rows);
            }
            continue;
        }
        if !op.ddl.is_empty() {
            let entry = per_node.entry(catalog.local_node_id.clone()).or_default();
            entry.2.extend(op.ddl);
        }
        if norm.is_empty() || op.rows.is_empty() {
            continue;
        }
        if let Some(sharded) = catalog.collection(&norm) {
            for row in op.rows {
                let row_val = JsonValue::Object(row.clone());
                let Some(shard) = sharded.route_row(&row_val) else {
                    return error_response(
                        400,
                        "missing_shard_key",
                        &format!("row missing non-null shard key `{}`", sharded.shard_key),
                        Some(request_id),
                        None,
                    );
                };
                let p_entry = per_node.entry(shard.primary_node.clone()).or_default();
                if !p_entry.1.contains(&shard.shard_id) {
                    p_entry.1.push(shard.shard_id);
                }
                p_entry.0.entry(norm.clone()).or_default().push(row.clone());
            }
        } else {
            let entry = per_node.entry(catalog.local_node_id.clone()).or_default();
            entry.0.entry(norm).or_default().extend(op.rows);
        }
    }

    if !top_level_ddl.is_empty() {
        if per_node.is_empty() {
            let targets: Vec<String> = if catalog.nodes.is_empty() {
                vec![catalog.local_node_id.clone()]
            } else {
                catalog
                    .nodes
                    .values()
                    .filter(|n| n.status == NodeStatus::Healthy)
                    .map(|n| n.node_id.clone())
                    .collect()
            };
            for nid in targets {
                per_node
                    .entry(nid)
                    .or_default()
                    .2
                    .extend(top_level_ddl.clone());
            }
        } else {
            for entry in per_node.values_mut() {
                let mut combined = top_level_ddl.clone();
                combined.append(&mut entry.2);
                entry.2 = combined;
            }
        }
    }

    if per_node.is_empty() {
        return error_response(
            400,
            "empty_tx",
            "no target participant operations resolved",
            Some(request_id),
            None,
        );
    }

    let mut participants = Vec::with_capacity(per_node.len());
    for (node_id, (cols, shard_ids, mut ddl)) in per_node {
        let mut entries = Vec::with_capacity(cols.len().max(1));
        for (col, rows) in cols {
            if rows.is_empty() {
                continue;
            }
            entries.push(IntentCollectionEntry {
                collection: col,
                rows,
                pk_cols: Vec::new(),
                field_types: HashMap::new(),
                ddl: std::mem::take(&mut ddl),
            });
        }
        if !ddl.is_empty() {
            entries.push(IntentCollectionEntry {
                collection: String::new(),
                rows: Vec::new(),
                pk_cols: Vec::new(),
                field_types: HashMap::new(),
                ddl,
            });
        }
        if !entries.is_empty() {
            participants.push(TxParticipantOp {
                node_id,
                entries,
                shard_ids,
                prepared: false,
                applied: false,
            });
        }
    }

    if participants.is_empty() {
        return HttpResponse::json_value(200, &json!({ "committed": true, "rows": 0 }));
    }

    let tx_lock = &context.cluster_runtime.tx_lock;
    let tx_id = match allocate_tx_id(database, tx_lock) {
        Ok(id) => id,
        Err(e) => {
            return error_response(
                503,
                "tx_alloc_failed",
                &e.to_string(),
                Some(request_id),
                None,
            );
        }
    };
    let now = now_micros();
    let opened = CoordinatorTxRecord {
        tx_id,
        state: CoordinatorTxState::Preparing,
        participants,
        created_us: now,
        updated_us: now,
        decision_epoch: catalog.generation,
        abort_reason: None,
    };
    // The record is durable (and, on a replicated coordinator, committed by a
    // quorum) before any participant prepares, so recovery always knows the
    // transaction exists.
    let mut rec = match update_tx_record(database, tx_lock, tx_id, |_| Some(opened)) {
        Ok(rec) => rec,
        Err(error) => return tx_log_failure(&error, request_id),
    };

    // Phase 1: prepare on every participant in parallel.
    let prepare_results: Vec<std::result::Result<(), (u16, String)>> = std::thread::scope(|s| {
        let handles: Vec<_> = rec
            .participants
            .iter()
            .map(|p| {
                let db = Arc::clone(database);
                let sess = session.clone();
                let payload = json!(ParticipantPrepareInput {
                    tx_id,
                    entries: p.entries.clone(),
                });
                let nid = p.node_id.clone();
                s.spawn(move || {
                    call_participant(
                        catalog,
                        &nid,
                        &db,
                        &sess,
                        "/v1/cluster/tx/prepare",
                        &payload,
                    )
                    .map(|_| ())
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| {
                h.join()
                    .unwrap_or_else(|_| Err((500, "tx prepare panicked".to_owned())))
            })
            .collect()
    });
    let mut refusal: Option<String> = None;
    for (idx, result) in prepare_results.into_iter().enumerate() {
        match result {
            Ok(()) => rec.participants[idx].prepared = true,
            Err((_, msg)) => {
                refusal.get_or_insert(msg);
            }
        }
    }

    if refusal.is_none() && faults.crash_before_decision() {
        return HttpResponse::json_value(
            503,
            &json!({
                "tx_id": tx_id,
                "state": "preparing",
                "error": {
                    "code": "coordinator_crashed_before_decision",
                    "message": format!("simulated coordinator crash before deciding tx {tx_id}")
                }
            }),
        );
    }

    // The decision, written once. Recovery may have aborted a transaction
    // that took too long; then this coordinator must follow that decision.
    let wanted = if refusal.is_some() {
        CoordinatorTxState::Aborted
    } else {
        CoordinatorTxState::Committed
    };
    let prepared_flags: Vec<bool> = rec.participants.iter().map(|p| p.prepared).collect();
    let reason = refusal.clone();
    let decided = update_tx_record(database, tx_lock, tx_id, |current| {
        let mut next = current?;
        for (participant, prepared) in next.participants.iter_mut().zip(&prepared_flags) {
            participant.prepared = *prepared;
        }
        next.state = wanted;
        next.abort_reason = reason;
        Some(next)
    });
    let rec = match decided {
        Ok(rec) => rec,
        Err(TxLogError::Decided(existing)) => existing,
        Err(error) => {
            // The decision may or may not be durable; recovery settles it
            // from the log, so nothing may be aborted here.
            return tx_log_failure(&error, request_id);
        }
    };

    if rec.state == CoordinatorTxState::Committed && faults.crash_after_decision() {
        return HttpResponse::json_value(
            503,
            &json!({
                "tx_id": tx_id,
                "state": "committed",
                "error": {
                    "code": "coordinator_crashed_after_decision",
                    "message": format!("simulated coordinator crash after persisting committed decision for tx {tx_id}")
                }
            }),
        );
    }

    let finished = settle_tx(database, tx_lock, catalog, session, rec);
    match finished.state {
        CoordinatorTxState::Committed | CoordinatorTxState::Completed
            if finished.abort_reason.is_none() =>
        {
            let total_rows: usize = finished
                .participants
                .iter()
                .flat_map(|p| p.entries.iter())
                .map(|e| e.rows.len())
                .sum();
            let pending: Vec<&String> = finished
                .participants
                .iter()
                .filter(|p| !p.applied)
                .map(|p| &p.node_id)
                .collect();
            HttpResponse::json_value(
                200,
                &json!({
                    "tx_id": tx_id,
                    "committed": true,
                    "state": finished.state,
                    "participants": finished.participants.iter().map(|p| &p.node_id).collect::<Vec<_>>(),
                    "pending_participants": pending,
                    "rows": total_rows,
                }),
            )
        }
        _ => error_response(
            409,
            "tx_prepare_aborted",
            &format!(
                "distributed tx {tx_id} aborted: {}",
                finished
                    .abort_reason
                    .as_deref()
                    .unwrap_or("a participant could not prepare")
            ),
            Some(request_id),
            None,
        ),
    }
}

fn tx_log_failure(error: &TxLogError, request_id: &str) -> HttpResponse {
    match error {
        TxLogError::Storage(e) => {
            let (status, code) = crate::http::classify(e);
            error_response(status, code, &e.to_string(), Some(request_id), None)
        }
        TxLogError::Decided(existing) => error_response(
            409,
            "tx_already_decided",
            &format!(
                "distributed tx {} is already {:?}",
                existing.tx_id, existing.state
            ),
            Some(request_id),
            None,
        ),
    }
}

/// Carry a decided transaction to every participant, then mark it completed.
///
/// A committed transaction is pushed with `commit` and an aborted one with
/// `abort`; both are idempotent at the participant. The record is marked
/// completed only when every participant acknowledged, so a participant that
/// is down keeps the transaction pending until a later pass reaches it.
fn settle_tx(
    database: &Arc<Database>,
    tx_lock: &parking_lot::Mutex<()>,
    catalog: &ShardCatalog,
    session: &Session,
    rec: CoordinatorTxRecord,
) -> CoordinatorTxRecord {
    let (endpoint, reason) = match rec.state {
        CoordinatorTxState::Committed => ("/v1/cluster/tx/commit", None),
        CoordinatorTxState::Aborted => (
            "/v1/cluster/tx/abort",
            Some(
                rec.abort_reason
                    .clone()
                    .unwrap_or_else(|| "aborted".to_owned()),
            ),
        ),
        _ => return rec,
    };
    let names: Vec<String> = rec.participants.iter().map(|p| p.node_id.clone()).collect();
    let payload = json!(ParticipantDecisionInput {
        tx_id: rec.tx_id,
        participants: names,
        reason,
    });
    let mut applied: Vec<bool> = rec.participants.iter().map(|p| p.applied).collect();
    for (participant, done) in rec.participants.iter().zip(applied.iter_mut()) {
        if *done {
            continue;
        }
        match call_participant(
            catalog,
            &participant.node_id,
            database,
            session,
            endpoint,
            &payload,
        ) {
            Ok(_) => *done = true,
            Err((code, msg)) => tracing::warn!(
                tx_id = rec.tx_id,
                node = %participant.node_id,
                code,
                %msg,
                "a participant has not acknowledged the decision yet"
            ),
        }
    }
    let complete = applied.iter().all(|done| *done);
    let state = rec.state;
    let tx_id = rec.tx_id;
    match update_tx_record(database, tx_lock, tx_id, |current| {
        let mut next = current?;
        for (participant, done) in next.participants.iter_mut().zip(&applied) {
            participant.applied |= *done;
        }
        if complete {
            next.state = CoordinatorTxState::Completed;
        }
        Some(next)
    }) {
        Ok(mut next) => {
            // Report what was decided, not only that it finished.
            if next.state == CoordinatorTxState::Completed
                && state == CoordinatorTxState::Aborted
                && next.abort_reason.is_none()
            {
                next.abort_reason = Some("aborted".to_owned());
            }
            next
        }
        Err(_) => {
            let mut fallback = rec;
            for (participant, done) in fallback.participants.iter_mut().zip(&applied) {
                participant.applied |= *done;
            }
            fallback
        }
    }
}

/// What one recovery pass did.
#[derive(Debug, Default, Serialize)]
pub(crate) struct RecoveryReport {
    pub recovered_committed: Vec<u64>,
    pub recovered_aborted: Vec<u64>,
    pub pending: Vec<u64>,
    pub forgotten: Vec<u64>,
    pub total_records: usize,
}

/// Settle every unfinished transaction in the coordinator log.
///
/// Runs only where the log can be written: on a standalone coordinator, or on
/// the Raft leader of a replicated one (the barrier fails anywhere else).
/// A `Preparing` record older than `prepare_timeout` is aborted through the
/// write-once log, so a coordinator that is still running and decides commit
/// at the same moment loses cleanly rather than splitting the outcome. A
/// completed record older than `retention` is removed, and its participants
/// are told to forget their decision.
pub(crate) fn recover_transactions(
    database: &Arc<Database>,
    tx_lock: &parking_lot::Mutex<()>,
    catalog: &ShardCatalog,
    session: &Session,
    only: Option<u64>,
    prepare_timeout: std::time::Duration,
    retention: std::time::Duration,
) -> SpydResult<RecoveryReport> {
    database.engine().replication_read_barrier()?;
    let records = scan_tx_records(database)?;
    let mut report = RecoveryReport {
        total_records: records.len(),
        ..RecoveryReport::default()
    };
    let now = now_micros();
    let age = |rec: &CoordinatorTxRecord| {
        std::time::Duration::from_micros(now.saturating_sub(rec.updated_us).max(0) as u64)
    };
    for rec in records {
        if only.is_some_and(|tx| tx != rec.tx_id) {
            continue;
        }
        let tx_id = rec.tx_id;
        let decided = match rec.state {
            CoordinatorTxState::Completed => {
                if age(&rec) >= retention {
                    forget_tx(database, tx_lock, catalog, session, &rec)?;
                    report.forgotten.push(tx_id);
                }
                continue;
            }
            CoordinatorTxState::Preparing => {
                if age(&rec) < prepare_timeout {
                    report.pending.push(tx_id);
                    continue;
                }
                match update_tx_record(database, tx_lock, tx_id, |current| {
                    let mut next = current?;
                    next.state = CoordinatorTxState::Aborted;
                    next.abort_reason = Some("the coordinator did not decide in time".to_owned());
                    Some(next)
                }) {
                    Ok(next) => next,
                    Err(TxLogError::Decided(existing)) => existing,
                    Err(TxLogError::Storage(e)) => return Err(e),
                }
            }
            CoordinatorTxState::Committed | CoordinatorTxState::Aborted => rec,
        };
        let state = decided.state;
        let settled = settle_tx(database, tx_lock, catalog, session, decided);
        if settled.state != CoordinatorTxState::Completed {
            report.pending.push(tx_id);
        } else if state == CoordinatorTxState::Committed {
            report.recovered_committed.push(tx_id);
        } else {
            report.recovered_aborted.push(tx_id);
        }
    }
    Ok(report)
}

/// Drop a completed record, after its participants forgot their decision.
fn forget_tx(
    database: &Arc<Database>,
    tx_lock: &parking_lot::Mutex<()>,
    catalog: &ShardCatalog,
    session: &Session,
    rec: &CoordinatorTxRecord,
) -> SpydResult<()> {
    let payload = json!(ParticipantDecisionInput {
        tx_id: rec.tx_id,
        participants: Vec::new(),
        reason: None,
    });
    for participant in &rec.participants {
        if call_participant(
            catalog,
            &participant.node_id,
            database,
            session,
            "/v1/cluster/tx/forget",
            &payload,
        )
        .is_err()
        {
            // Try again on a later pass; the record stays until every
            // participant has forgotten.
            return Ok(());
        }
    }
    let _g = tx_lock.lock();
    let engine = database.engine();
    let term = engine.replication_read_barrier()?;
    let _scope = (term > 0).then(|| engine.replication_term_scope(term));
    engine.remove(&tx_log_key(rec.tx_id))?;
    Ok(())
}

/// `POST /v1/cluster/tx`
pub(crate) fn cluster_tx_execute(
    request: &HttpRequest,
    session: &Session,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    if let Err(resp) = ensure_not_fenced(database, request_id) {
        return resp;
    }
    if !is_json(request.header("content-type")) {
        return error_response(
            415,
            "unsupported_media_type",
            "the body must be application/json",
            Some(request_id),
            None,
        );
    }
    let input: DistributedTxRequest = match serde_json::from_slice(&request.body) {
        Ok(v) => v,
        Err(e) => {
            return error_response(400, "invalid_json", &e.to_string(), Some(request_id), None);
        }
    };
    let faults = FaultPlan::from_request(&input);
    let mut ops = input.operations;
    if let Some(col) = input.collection
        && !input.rows.is_empty()
    {
        ops.push(TxOpInput {
            collection: col,
            rows: input.rows,
            ddl: Vec::new(),
            node_id: None,
        });
    }
    let cat = {
        let _g = context.cluster_lock.lock();
        match load_catalog(database, request_id) {
            Ok(c) => c,
            Err(resp) => return resp,
        }
    };
    execute_distributed_tx_with_ddl(
        DistributedTxEnv {
            catalog: &cat,
            context,
            database,
            session,
            request_id,
        },
        ops,
        input.ddl,
        faults,
    )
}

fn local_tx_prepare(
    input: ParticipantPrepareInput,
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = ensure_not_fenced(database, request_id) {
        return resp;
    }
    // Every prepare is a real transaction: the DDL and the rows run inside it,
    // so constraint and type errors surface now, while the coordinator can
    // still abort, and never after it decided to commit.
    let mut tx = database.begin();
    for entry in &input.entries {
        for ddl_stmt in &entry.ddl {
            if let Err(e) = tx.execute(session, ddl_stmt) {
                return error_response(
                    400,
                    "tx_ddl_prepare_failed",
                    &e.to_string(),
                    Some(request_id),
                    None,
                );
            }
        }
        if entry.collection.is_empty() || entry.rows.is_empty() {
            continue;
        }
        if let Err((code, msg)) = ensure_valid_ident(&entry.collection, "collection") {
            return error_response(code, "invalid_collection", &msg, Some(request_id), None);
        }
        let norm = normalize_collection_name(&entry.collection);
        let Some(col) = tx.catalog().collection_str(&norm) else {
            return error_response(
                404,
                "unknown_collection",
                &format!("collection `{norm}` does not exist on participant"),
                Some(request_id),
                None,
            );
        };
        let meta = CollectionMeta {
            pk_cols: col
                .primary_key
                .iter()
                .filter_map(|id| col.field_by_id(*id).map(|f| f.name.clone()))
                .collect(),
            field_types: col
                .live_fields()
                .map(|f| (f.name.clone(), format!("{:?}", f.data_type)))
                .collect(),
        };
        for row in &entry.rows {
            let (sql, params) = match format_upsert_or_insert_query(&norm, &meta, row) {
                Ok(q) => q,
                Err((code, msg)) => {
                    return error_response(
                        code,
                        "tx_row_prepare_failed",
                        &msg,
                        Some(request_id),
                        None,
                    );
                }
            };
            if let Err(e) = tx.execute_with(session, &sql, &params) {
                return error_response(
                    400,
                    "tx_row_prepare_failed",
                    &e.to_string(),
                    Some(request_id),
                    None,
                );
            }
        }
    }
    let mut prepared = match tx.into_prepared("tx-participant") {
        Ok(p) => p,
        Err(e) => {
            return error_response(
                409,
                "tx_prepare_failed",
                &e.to_string(),
                Some(request_id),
                None,
            );
        }
    };
    // The decision lives in the coordinator's replicated log, not here, so an
    // undecided intent must survive this participant's restart.
    prepared.origin = IntentOrigin::Remote;
    match database.prepare_distributed(input.tx_id, &prepared) {
        Ok(PrepareOutcome::Prepared) => {
            HttpResponse::json_value(200, &json!({ "prepared": true, "tx_id": input.tx_id }))
        }
        Ok(PrepareOutcome::AlreadyCommitted) => HttpResponse::json_value(
            200,
            &json!({ "prepared": true, "idempotent": true, "tx_id": input.tx_id }),
        ),
        Err(e) => {
            let status = if is_conflict(&e) { 409 } else { 500 };
            error_response(
                status,
                "tx_prepare_failed",
                &e.to_string(),
                Some(request_id),
                None,
            )
        }
    }
}

fn is_conflict(error: &SpydError) -> bool {
    matches!(
        error,
        SpydError::Query(spyd_core::error::QueryError::SerializationConflict(_))
    )
}

/// `POST /v1/cluster/tx/prepare`
pub(crate) fn cluster_tx_prepare(
    request: &HttpRequest,
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    if !is_json(request.header("content-type")) {
        return error_response(
            415,
            "unsupported_media_type",
            "the body must be application/json",
            Some(request_id),
            None,
        );
    }
    let input: ParticipantPrepareInput = match serde_json::from_slice(&request.body) {
        Ok(v) => v,
        Err(e) => {
            return error_response(400, "invalid_json", &e.to_string(), Some(request_id), None);
        }
    };
    local_tx_prepare(input, session, database, request_id)
}

fn local_tx_commit(
    input: ParticipantDecisionInput,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    // The rows, the commit decision, and the removal of the intent are one
    // storage batch, so a crash can never apply the rows twice or lose them.
    match database.commit_distributed(input.tx_id, &input.participants) {
        Ok(CommitOutcome::Committed) => HttpResponse::json_value(
            200,
            &json!({ "committed": true, "idempotent": false, "tx_id": input.tx_id }),
        ),
        Ok(CommitOutcome::AlreadyCommitted) => HttpResponse::json_value(
            200,
            &json!({ "committed": true, "idempotent": true, "tx_id": input.tx_id }),
        ),
        Err(e) if is_conflict(&e) => error_response(
            409,
            "tx_already_aborted",
            &e.to_string(),
            Some(request_id),
            None,
        ),
        Err(SpydError::InvalidArgument(message)) => error_response(
            404,
            "missing_prepared_intent",
            &message,
            Some(request_id),
            None,
        ),
        Err(e) => error_response(
            500,
            "tx_apply_failed",
            &e.to_string(),
            Some(request_id),
            None,
        ),
    }
}

/// `POST /v1/cluster/tx/commit`
pub(crate) fn cluster_tx_commit(
    request: &HttpRequest,
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    if !is_json(request.header("content-type")) {
        return error_response(
            415,
            "unsupported_media_type",
            "the body must be application/json",
            Some(request_id),
            None,
        );
    }
    let input: ParticipantDecisionInput = match serde_json::from_slice(&request.body) {
        Ok(v) => v,
        Err(e) => {
            return error_response(400, "invalid_json", &e.to_string(), Some(request_id), None);
        }
    };
    local_tx_commit(input, database, request_id)
}

fn local_tx_abort(
    input: ParticipantDecisionInput,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    let reason = input.reason.unwrap_or_else(|| "aborted".to_owned());
    match database.abort_distributed(input.tx_id, &input.participants, &reason) {
        Ok(()) => HttpResponse::json_value(200, &json!({ "aborted": true, "tx_id": input.tx_id })),
        Err(e) if is_conflict(&e) => error_response(
            409,
            "tx_already_committed",
            &e.to_string(),
            Some(request_id),
            None,
        ),
        Err(e) => error_response(
            500,
            "decision_write_failed",
            &e.to_string(),
            Some(request_id),
            None,
        ),
    }
}

/// `POST /v1/cluster/tx/abort`
pub(crate) fn cluster_tx_abort(
    request: &HttpRequest,
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    if !is_json(request.header("content-type")) {
        return error_response(
            415,
            "unsupported_media_type",
            "the body must be application/json",
            Some(request_id),
            None,
        );
    }
    let input: ParticipantDecisionInput = match serde_json::from_slice(&request.body) {
        Ok(v) => v,
        Err(e) => {
            return error_response(400, "invalid_json", &e.to_string(), Some(request_id), None);
        }
    };
    local_tx_abort(input, database, request_id)
}

fn local_tx_forget(
    input: ParticipantDecisionInput,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    match database.forget_decision(input.tx_id) {
        Ok(forgotten) => HttpResponse::json_value(
            200,
            &json!({ "forgotten": forgotten, "tx_id": input.tx_id }),
        ),
        Err(e) => error_response(
            500,
            "tx_forget_failed",
            &e.to_string(),
            Some(request_id),
            None,
        ),
    }
}

/// `POST /v1/cluster/tx/forget`: drop the decision of a finished transaction.
pub(crate) fn cluster_tx_forget(
    request: &HttpRequest,
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    if !is_json(request.header("content-type")) {
        return error_response(
            415,
            "unsupported_media_type",
            "the body must be application/json",
            Some(request_id),
            None,
        );
    }
    let input: ParticipantDecisionInput = match serde_json::from_slice(&request.body) {
        Ok(v) => v,
        Err(e) => {
            return error_response(400, "invalid_json", &e.to_string(), Some(request_id), None);
        }
    };
    local_tx_forget(input, database, request_id)
}

/// `POST /v1/cluster/tx/recover`
pub(crate) fn cluster_tx_recover(
    request: &HttpRequest,
    session: &Session,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    let filter: RecoverTxInput = if request.body.is_empty() {
        RecoverTxInput::default()
    } else if !is_json(request.header("content-type")) {
        return error_response(
            415,
            "unsupported_media_type",
            "the body must be application/json",
            Some(request_id),
            None,
        );
    } else {
        match serde_json::from_slice(&request.body) {
            Ok(v) => v,
            Err(e) => {
                return error_response(400, "invalid_json", &e.to_string(), Some(request_id), None);
            }
        }
    };
    let cat = {
        let _g = context.cluster_lock.lock();
        match load_catalog(database, request_id) {
            Ok(c) => c,
            Err(resp) => return resp,
        }
    };
    let (prepare_timeout, retention) = {
        let configuration = context.configuration.read();
        (
            configuration.distributed_tx_timeout(),
            configuration.distributed_tx_retention(),
        )
    };
    match recover_transactions(
        database,
        &context.cluster_runtime.tx_lock,
        &cat,
        &Session::system(),
        filter.tx_id,
        prepare_timeout,
        retention,
    ) {
        Ok(report) => HttpResponse::json_value(200, &report),
        Err(e) => {
            let (status, code) = crate::http::classify(&e);
            error_response(status, code, &e.to_string(), Some(request_id), None)
        }
    }
}
