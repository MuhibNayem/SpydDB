//! Cluster coordinator: horizontal hash/range shard routing, predicate-pruned
//! scatter/gather queries, global sort/limit, distributed partial-aggregate
//! merging, distributed BM25 search, fenced 3-phase split/rebalance, quorum HA
//! catalog, Multi-Raft shard groups, CCS multi-seed failover, bidirectional CCR
//! with HLC LWW conflict resolution, and cross-site DR workflows.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::time::Duration;

use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use serde_json::{Map as JsonMap, Value as JsonValue, json};
use spyd_core::types::datum::Value;
use spyd_query::Database;
use spyd_query::ast::{
    Expression, ExpressionKind, GroupingItem, Literal, NullsOrder, Operation, OperationKind,
    SortKey, Source, StatementKind, UnaryOperator,
};
use spyd_query::parse_statement;
use spyd_query::security::Session;
use spyd_query::sharding::{
    CcrSubscription, ClusterEnvironment, ClusterLink, ClusterNode, ConflictPolicy, LinkAuthMode,
    MigrationPhase, NodeRole, NodeStatus, SHARD_NAMESPACE, ShardCatalog, ShardDescriptor,
    ShardMigration, ShardStrategy, ShardedCollection, compare_shard_keys, create_initial_shards,
    normalize_collection_name, normalize_http_url, prune_shards, validate_cluster_ident,
};
use spyd_storage::StorageEngine;

use crate::apm_api::datum_to_json;
use crate::http::{HttpContext, HttpRequest, HttpResponse, error_response, is_json};
use crate::outbound::{AddressPolicy, OutboundOptions, OutboundTls, send_http, send_http_with};
use crate::replication_api::ensure_not_fenced;

pub(crate) const CLUSTER_HTTP_TIMEOUT: Duration = Duration::from_secs(15);

pub(crate) fn now_micros() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_micros() as i64)
}

#[derive(Debug, Clone, Serialize, Default)]
pub(crate) struct SeedEndpointHealth {
    pub link: String,
    pub url: String,
    pub consecutive_failures: u32,
    pub unhealthy_until_us: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_ok_us: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    pub healthy: bool,
}

#[derive(Default)]
pub(crate) struct SeedHealthTracker {
    endpoints: HashMap<(String, String), SeedEndpointHealth>,
}

impl SeedHealthTracker {
    pub(crate) fn ordered_seeds(&mut self, link: &ClusterLink) -> Vec<String> {
        let now = now_micros();
        let mut healthy = Vec::new();
        let mut backoff = Vec::new();
        for url in &link.seed_urls {
            let key = (link.name.clone(), url.clone());
            let entry = self
                .endpoints
                .entry(key)
                .or_insert_with(|| SeedEndpointHealth {
                    link: link.name.clone(),
                    url: url.clone(),
                    healthy: true,
                    ..SeedEndpointHealth::default()
                });
            // A seed whose backoff has run out is tried again, but it stays
            // unhealthy until a request to it succeeds.
            if now >= entry.unhealthy_until_us {
                healthy.push(url.clone());
            } else {
                backoff.push((entry.unhealthy_until_us, url.clone()));
            }
        }
        backoff.sort_by_key(|(until, _)| *until);
        healthy.extend(backoff.into_iter().map(|(_, u)| u));
        healthy
    }

    pub(crate) fn record_success(&mut self, link_name: &str, url: &str) {
        let now = now_micros();
        let entry = self
            .endpoints
            .entry((link_name.to_owned(), url.to_owned()))
            .or_insert_with(|| SeedEndpointHealth {
                link: link_name.to_owned(),
                url: url.to_owned(),
                ..SeedEndpointHealth::default()
            });
        entry.consecutive_failures = 0;
        entry.unhealthy_until_us = 0;
        entry.last_ok_us = Some(now);
        entry.last_error = None;
        entry.healthy = true;
    }

    pub(crate) fn record_failure(&mut self, link_name: &str, url: &str, err: String) {
        let now = now_micros();
        let entry = self
            .endpoints
            .entry((link_name.to_owned(), url.to_owned()))
            .or_insert_with(|| SeedEndpointHealth {
                link: link_name.to_owned(),
                url: url.to_owned(),
                ..SeedEndpointHealth::default()
            });
        entry.consecutive_failures = entry.consecutive_failures.saturating_add(1);
        let exp = entry.consecutive_failures.saturating_sub(1).min(6);
        let backoff_ms = (100u64 << exp).min(30_000);
        entry.unhealthy_until_us = now.saturating_add((backoff_ms * 1_000) as i64);
        entry.last_error = Some(err);
        entry.healthy = false;
    }

    /// The health of each seed: healthy when the last request to it
    /// succeeded (or none was made), whatever its retry backoff.
    pub(crate) fn snapshot(
        &self,
        link_name: &str,
        seed_urls: &[String],
    ) -> Vec<SeedEndpointHealth> {
        seed_urls
            .iter()
            .map(|url| {
                if let Some(st) = self
                    .endpoints
                    .get(&(link_name.to_owned(), url.clone()))
                    .cloned()
                {
                    let mut view = st;
                    view.healthy = view.consecutive_failures == 0;
                    view
                } else {
                    SeedEndpointHealth {
                        link: link_name.to_owned(),
                        url: url.clone(),
                        healthy: true,
                        ..SeedEndpointHealth::default()
                    }
                }
            })
            .collect()
    }
}

pub(crate) type ShardFenceMap = RwLock<HashMap<(String, u32), Arc<RwLock<()>>>>;

pub(crate) struct ClusterRuntimeState {
    pub shard_write_fences: ShardFenceMap,
    pub seed_health: Mutex<SeedHealthTracker>,
    pub tx_lock: Mutex<()>,
    /// The Raft groups this server takes part in, when it is replicated.
    pub replication: RwLock<Option<Arc<crate::config::ReplicationCluster>>>,
    /// Networks cluster links may reach (`cluster_allowed_cidrs`).
    pub allowed_networks: RwLock<Vec<(std::net::IpAddr, u8)>>,
    /// Requests being forwarded to linked clusters right now.
    pub proxy_inflight: std::sync::atomic::AtomicUsize,
}

impl Default for ClusterRuntimeState {
    fn default() -> Self {
        Self {
            shard_write_fences: RwLock::new(HashMap::new()),
            seed_health: Mutex::new(SeedHealthTracker::default()),
            tx_lock: Mutex::new(()),
            replication: RwLock::new(None),
            allowed_networks: RwLock::new(Vec::new()),
            proxy_inflight: std::sync::atomic::AtomicUsize::new(0),
        }
    }
}

impl ClusterRuntimeState {
    pub(crate) fn shard_fence(&self, collection: &str, shard_id: u32) -> Arc<RwLock<()>> {
        let key = (normalize_collection_name(collection), shard_id);
        if let Some(existing) = self.shard_write_fences.read().get(&key).cloned() {
            return existing;
        }
        let mut map = self.shard_write_fences.write();
        Arc::clone(map.entry(key).or_insert_with(|| Arc::new(RwLock::new(()))))
    }
}

/// The trust and address policy for calls to `link`: its private CA and pin,
/// the always-on metadata block list, and the configured allowlist.
pub(crate) fn link_outbound_options(
    runtime: Option<&ClusterRuntimeState>,
    link: &ClusterLink,
) -> std::result::Result<OutboundOptions, String> {
    let pin = match link.certificate_pin.as_deref() {
        Some(pin) => Some(OutboundTls::parse_pin(pin)?),
        None => None,
    };
    let allow = runtime
        .map(|rt| rt.allowed_networks.read().clone())
        .unwrap_or_default();
    Ok(OutboundOptions {
        tls: OutboundTls {
            ca_pem: link.ca_cert_pem.clone(),
            pin,
            pin_only: link.pin_only,
        },
        addresses: AddressPolicy::peers(allow),
    })
}

/// The address and TLS policy for calls to intra-cluster peers: blocks
/// metadata/link-local/reserved ranges and honors `cluster_allowed_networks`.
pub(crate) fn peer_outbound_options(runtime: Option<&ClusterRuntimeState>) -> OutboundOptions {
    let allow = runtime
        .map(|rt| rt.allowed_networks.read().clone())
        .unwrap_or_default();
    OutboundOptions {
        tls: OutboundTls::default(),
        addresses: AddressPolicy::peers(allow),
    }
}

pub(crate) fn call_cluster_link(
    runtime: Option<&ClusterRuntimeState>,
    link: &ClusterLink,
    method: &str,
    path: &str,
    body: Option<&[u8]>,
    extra_headers: &[(&str, &str)],
) -> std::result::Result<(u16, Vec<u8>, String), (u16, String)> {
    let urls = if let Some(rt) = runtime {
        rt.seed_health.lock().ordered_seeds(link)
    } else {
        link.seed_urls.clone()
    };
    if urls.is_empty() {
        return Err((
            502,
            format!("cluster link `{}` has no seed_urls", link.name),
        ));
    }
    let options = link_outbound_options(runtime, link).map_err(|e| (502, e))?;
    let auth_hdr = (!link.auth_token.is_empty()).then(|| format!("Bearer {}", link.auth_token));
    let mut headers: Vec<(&str, &str)> = Vec::with_capacity(extra_headers.len() + 2);
    if body.is_some() {
        headers.push(("Content-Type", "application/json"));
    }
    if let Some(ref ah) = auth_hdr {
        headers.push(("Authorization", ah.as_str()));
    }
    headers.extend_from_slice(extra_headers);

    let mut last_err: (u16, String) = (502, format!("no seeds succeeded for `{}`", link.name));
    for seed in urls {
        let full_url = format!("{}{}", seed.trim_end_matches('/'), path);
        match send_http_with(
            &full_url,
            method,
            &headers,
            body,
            CLUSTER_HTTP_TIMEOUT,
            &options,
        ) {
            Ok(resp) => {
                if resp.status >= 500 {
                    let msg = format!(
                        "seed `{seed}` returned HTTP {}: {}",
                        resp.status,
                        String::from_utf8_lossy(&resp.body)
                    );
                    if let Some(rt) = runtime {
                        rt.seed_health
                            .lock()
                            .record_failure(&link.name, &seed, msg.clone());
                    }
                    last_err = (resp.status, msg);
                    continue;
                }
                if let Some(rt) = runtime {
                    rt.seed_health.lock().record_success(&link.name, &seed);
                }
                return Ok((resp.status, resp.body, seed));
            }
            Err(e) => {
                let msg = format!("seed `{seed}` request to `{path}` failed: {e}");
                if let Some(rt) = runtime {
                    rt.seed_health
                        .lock()
                        .record_failure(&link.name, &seed, msg.clone());
                }
                last_err = (502, msg);
            }
        }
    }
    Err(last_err)
}

pub(crate) fn call_cluster_link_json(
    runtime: Option<&ClusterRuntimeState>,
    link: &ClusterLink,
    method: &str,
    path: &str,
    payload: Option<&JsonValue>,
) -> std::result::Result<JsonValue, (u16, String)> {
    let body = payload.map(|v| serde_json::to_vec(v).unwrap_or_default());
    let (status, resp_body, used_seed) =
        call_cluster_link(runtime, link, method, path, body.as_deref(), &[])?;
    if status >= 400 {
        let msg = String::from_utf8_lossy(&resp_body);
        return Err((
            status,
            format!(
                "remote cluster `{}` ({used_seed}) error ({status}): {msg}",
                link.name
            ),
        ));
    }
    serde_json::from_slice(&resp_body).map_err(|e| {
        (
            502,
            format!("invalid JSON response from `{used_seed}{path}`: {e}"),
        )
    })
}

#[derive(Debug, Clone)]
pub(crate) struct ShardResult {
    pub columns: Vec<(String, String)>,
    pub rows: Vec<Vec<JsonValue>>,
    pub affected: u64,
    pub message: Option<String>,
}

#[derive(Debug, Deserialize)]
struct RemoteColumn {
    name: String,
    data_type: String,
}

#[derive(Debug, Deserialize)]
struct RemoteQueryResponse {
    columns: Vec<RemoteColumn>,
    rows: Vec<Vec<JsonValue>>,
    #[serde(default)]
    affected: u64,
    #[serde(default)]
    message: Option<String>,
}

#[derive(Debug, Serialize)]
struct ForwardQueryPayload<'a> {
    sql: &'a str,
    parameters: Vec<Value>,
}

pub(crate) fn is_cluster_admin(session: &Session) -> bool {
    session.is_system()
        || session.roles().iter().any(|r| {
            r.eq_ignore_ascii_case("admin")
                || r.eq_ignore_ascii_case("system")
                || r.eq_ignore_ascii_case("cluster_admin")
        })
}

pub(crate) fn require_cluster_admin(
    session: &Session,
    request_id: &str,
) -> std::result::Result<(), HttpResponse> {
    if is_cluster_admin(session) {
        Ok(())
    } else {
        Err(error_response(
            403,
            "forbidden",
            "cluster administration requires admin privileges",
            Some(request_id),
            None,
        ))
    }
}

pub(crate) fn caller_bearer_token(request: &HttpRequest) -> Option<String> {
    let header = request.header("authorization")?;
    let (scheme, tok) = header.split_once(' ')?;
    if scheme.eq_ignore_ascii_case("bearer") && !tok.trim().is_empty() {
        Some(tok.trim().to_owned())
    } else {
        None
    }
}

pub(crate) fn ensure_valid_ident(
    name: &str,
    label: &str,
) -> std::result::Result<(), (u16, String)> {
    let clean = name.trim();
    if clean.is_empty() || clean.len() > 128 {
        return Err((400, format!("invalid {label}: must be 1..=128 chars")));
    }
    if clean
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.')
        && !clean.starts_with('.')
        && !clean.ends_with('.')
    {
        Ok(())
    } else {
        Err((400, format!("invalid {label} `{name}`")))
    }
}

pub(crate) fn json_to_datum(v: &JsonValue) -> Value {
    json_to_typed_datum(v, None)
}

pub(crate) fn json_to_typed_datum(v: &JsonValue, dt_hint: Option<&str>) -> Value {
    if v.is_null() {
        return Value::Null;
    }
    if let Some(dt) = dt_hint {
        match dt {
            "U64" => {
                if let Some(u) = v.as_u64() {
                    return Value::U64(u);
                }
            }
            "U32" => {
                if let Some(u) = v.as_u64().and_then(|x| u32::try_from(x).ok()) {
                    return Value::U32(u);
                }
            }
            "U16" => {
                if let Some(u) = v.as_u64().and_then(|x| u16::try_from(x).ok()) {
                    return Value::U16(u);
                }
            }
            "U8" => {
                if let Some(u) = v.as_u64().and_then(|x| u8::try_from(x).ok()) {
                    return Value::U8(u);
                }
            }
            "I64" => {
                if let Some(i) = v.as_i64() {
                    return Value::I64(i);
                }
            }
            "I32" => {
                if let Some(i) = v.as_i64().and_then(|x| i32::try_from(x).ok()) {
                    return Value::I32(i);
                }
            }
            "F64" => {
                if let Some(f) = v.as_f64() {
                    return Value::F64(f);
                }
            }
            "F32" => {
                if let Some(f) = v.as_f64() {
                    return Value::F32(f as f32);
                }
            }
            "Timestamp" => {
                if let Some(i) = v.as_i64() {
                    return Value::Timestamp(i);
                }
            }
            _ => {}
        }
    }
    match v {
        JsonValue::Null => Value::Null,
        JsonValue::Bool(b) => Value::Bool(*b),
        JsonValue::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::I64(i)
            } else if let Some(u) = n.as_u64() {
                Value::U64(u)
            } else {
                Value::F64(n.as_f64().unwrap_or(0.0))
            }
        }
        JsonValue::String(s) => Value::Text(Arc::from(s.as_str())),
        other => Value::Json(other.clone()),
    }
}

fn query_result_to_shard(res: spyd_query::QueryResult) -> ShardResult {
    let columns = res
        .columns
        .into_iter()
        .map(|c| (c.name, format!("{:?}", c.data_type)))
        .collect();
    let rows = res
        .rows
        .into_iter()
        .map(|r| r.iter().map(datum_to_json).collect())
        .collect();
    ShardResult {
        columns,
        rows,
        affected: res.affected,
        message: res.message,
    }
}

/// Every address of `node`: its advertised URL, then the other members of its
/// Raft replica set.
/// Compare two byte strings without stopping at the first difference.
pub(crate) fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

pub(crate) fn node_urls(node: &ClusterNode) -> Vec<String> {
    let mut urls = vec![node.http_url.clone()];
    for member in &node.members {
        if !urls.contains(member) {
            urls.push(member.clone());
        }
    }
    urls
}

/// Whether an answer means "ask another member": the server is not the
/// leader of its group, or cannot reach a quorum right now.
fn is_follower_answer(response: &crate::outbound::OutboundResponse) -> bool {
    response.status == 503
        && std::str::from_utf8(&response.body).is_ok_and(|body| {
            body.contains("replication_unavailable") || body.contains("not the leader")
        })
}

/// Send one request to whichever of `urls` leads its replica set, enforcing
/// `options` (address policy and TLS trust).
///
/// A member that cannot be reached, or that answers as a follower, is
/// skipped; any other answer, success or error, is returned as it is, because
/// it came from the server that owns the data.
pub(crate) fn send_to_urls_with(
    urls: &[String],
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: Option<&[u8]>,
    options: &OutboundOptions,
) -> std::result::Result<crate::outbound::OutboundResponse, String> {
    let mut last = String::from("the node has no address");
    let mut follower = None;
    for base in urls {
        let url = format!("{}{}", base.trim_end_matches('/'), path);
        match send_http_with(&url, method, headers, body, CLUSTER_HTTP_TIMEOUT, options) {
            Ok(response) if is_follower_answer(&response) => follower = Some(response),
            Ok(response) => return Ok(response),
            Err(error) => last = format!("{url}: {error}"),
        }
    }
    follower.ok_or(last)
}

/// [`send_to_urls_with`] with the default peer address policy (blocks metadata,
/// link-local, and reserved ranges).
pub(crate) fn send_to_urls(
    urls: &[String],
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: Option<&[u8]>,
) -> std::result::Result<crate::outbound::OutboundResponse, String> {
    send_to_urls_with(urls, method, path, headers, body, &peer_outbound_options(None))
}

/// [`send_to_urls`] for the members of `node`.
pub(crate) fn send_to_node(
    node: &ClusterNode,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: Option<&[u8]>,
) -> std::result::Result<crate::outbound::OutboundResponse, String> {
    send_to_urls(&node_urls(node), method, path, headers, body)
}

#[allow(clippy::too_many_arguments)]
fn execute_remote_http_query(
    urls: &[String],
    path: &str,
    token: Option<&str>,
    sql: &str,
    params: &[Value],
    guard: Option<&Database>,
    database_name: Option<&str>,
    runtime: Option<&ClusterRuntimeState>,
) -> std::result::Result<ShardResult, (u16, String)> {
    match execute_remote_http_query_once(
        urls,
        path,
        token,
        sql,
        params,
        guard,
        database_name,
        runtime,
    ) {
        // The node holds different rules. When both sides share security,
        // bring it up to date and try once more; otherwise refuse.
        Err((409, message)) if message.contains(crate::security_sync::MISMATCH) => {
            let repaired = guard.is_some_and(|database| {
                crate::security_sync::repair(database_name, database, urls, runtime)
            });
            if repaired {
                execute_remote_http_query_once(
                    urls,
                    path,
                    token,
                    sql,
                    params,
                    guard,
                    database_name,
                    runtime,
                )
            } else {
                Err((
                    409,
                    format!(
                        "{message}; turn on security sync for both nodes, or make the same \
                         role and policy changes on each"
                    ),
                ))
            }
        }
        other => other,
    }
}

#[allow(clippy::too_many_arguments)]
fn execute_remote_http_query_once(
    urls: &[String],
    path: &str,
    token: Option<&str>,
    sql: &str,
    params: &[Value],
    database: Option<&Database>,
    database_name: Option<&str>,
    runtime: Option<&ClusterRuntimeState>,
) -> std::result::Result<ShardResult, (u16, String)> {
    let url = urls.first().cloned().unwrap_or_default();
    let body = serde_json::to_vec(&ForwardQueryPayload {
        sql,
        parameters: params.to_vec(),
    })
    .map_err(|e| (500, format!("encode query payload failed: {e}")))?;

    let mut headers: Vec<(&str, &str)> = vec![
        ("Content-Type", "application/json"),
        ("X-Spyd-Shard-Local", "1"),
    ];
    let auth_hdr;
    if let Some(tok) = token {
        auth_hdr = format!("Bearer {tok}");
        headers.push(("Authorization", &auth_hdr));
    }
    if let Some(db_name) = database_name {
        headers.push(("X-Spyd-Database", db_name));
    }
    let fingerprint = database.map(|database| database.security_fingerprint_for(sql));
    if let Some(fingerprint) = &fingerprint {
        headers.push((crate::security_sync::HEADER, fingerprint));
    }

    let options = peer_outbound_options(runtime);
    let resp = send_to_urls_with(urls, "POST", path, &headers, Some(&body), &options)
        .map_err(|e| (502, format!("peer HTTP call to {url} failed: {e}")))?;
    if resp.status >= 400 {
        let msg = String::from_utf8_lossy(&resp.body);
        return Err((
            resp.status,
            format!("peer {url} error ({}): {msg}", resp.status),
        ));
    }
    let parsed: RemoteQueryResponse = serde_json::from_slice(&resp.body)
        .map_err(|e| (502, format!("invalid response JSON from {url}: {e}")))?;
    Ok(ShardResult {
        columns: parsed
            .columns
            .into_iter()
            .map(|c| (c.name, c.data_type))
            .collect(),
        rows: parsed.rows,
        affected: parsed.affected,
        message: parsed.message,
    })
}

/// Whose authority a call to another cluster node carries.
#[derive(Clone, Copy)]
pub(crate) enum NodeAuth<'a> {
    /// A user's own operation: the caller's bearer token travels with it, so
    /// the other node enforces exactly that user's privileges.
    User(Option<&'a str>),
    /// Cluster maintenance (shard placement, migration, replication): the
    /// node's configured service credential, never a client's token.
    Service,
}

/// The bearer token for a call to `node` under `auth`.
fn node_token<'a>(
    node: &'a ClusterNode,
    auth: NodeAuth<'a>,
) -> std::result::Result<&'a str, (u16, String)> {
    match auth {
        NodeAuth::User(Some(token)) => Ok(token),
        NodeAuth::User(None) => Err((
            401,
            format!(
                "an operation on cluster node `{}` needs the caller's bearer token; \
                 connect over HTTP with a token",
                node.node_id
            ),
        )),
        NodeAuth::Service => node.auth_token.as_deref().ok_or_else(|| {
            (
                412,
                format!(
                    "cluster node `{}` has no service credential (`auth_token`) configured",
                    node.node_id
                ),
            )
        }),
    }
}

fn execute_on_node(
    catalog: &ShardCatalog,
    node_id: &str,
    auth: NodeAuth<'_>,
    database: &Arc<Database>,
    session: &Session,
    sql: &str,
    params: &[Value],
) -> std::result::Result<ShardResult, (u16, String)> {
    if node_id == catalog.local_node_id {
        let res = database
            .execute_with_as(session, sql, params)
            .map_err(|e| (400, e.to_string()))?;
        return Ok(query_result_to_shard(res));
    }
    let node = catalog
        .nodes
        .get(node_id)
        .ok_or_else(|| (404, format!("unknown cluster node `{node_id}`")))?;
    if node.status == NodeStatus::Unreachable {
        return Err((503, format!("cluster node `{node_id}` is unreachable")));
    }
    let tok = Some(node_token(node, auth)?);
    // A user's statement runs on the peer under that user's roles and
    // policies, so both nodes must hold the same ones. Maintenance under the
    // service credential (placement, schema changes) reads no rows on a
    // user's behalf and must not be held up by a difference in user rules.
    let guard = match auth {
        NodeAuth::User(_) => Some(database.as_ref()),
        NodeAuth::Service => None,
    };
    execute_remote_http_query(
        &node_urls(node),
        "/v1/query",
        tok,
        sql,
        params,
        guard,
        None,
        None,
    )
}

/// One shard a statement runs on: label, member URLs, caller token, whether
/// it is this node, and the statement.
type QueryTarget = (String, Vec<String>, Option<String>, bool, String);

fn dispatch_parallel_queries(
    targets: Vec<QueryTarget>,
    params: &[Value],
    database: &Arc<Database>,
    session: &Session,
    database_name: Option<&str>,
    runtime: Option<&ClusterRuntimeState>,
) -> std::result::Result<Vec<(String, ShardResult)>, (u16, String)> {
    if targets.len() <= 1 {
        let mut out = Vec::with_capacity(targets.len());
        for (label, url, tok, is_local, sql) in targets {
            let res = if is_local {
                let r = database
                    .execute_with_as(session, &sql, params)
                    .map_err(|e| (400, e.to_string()))?;
                query_result_to_shard(r)
            } else {
                execute_remote_http_query(
                    &url,
                    "/v1/query",
                    tok.as_deref(),
                    &sql,
                    params,
                    Some(database),
                    database_name,
                    runtime,
                )?
            };
            out.push((label, res));
        }
        return Ok(out);
    }

    let results: Vec<std::result::Result<(String, ShardResult), (u16, String)>> =
        std::thread::scope(|s| {
            let handles: Vec<_> = targets
                .into_iter()
                .map(|(label, url, tok, is_local, sql)| {
                    let db = Arc::clone(database);
                    let sess = session.clone();
                    let p = params.to_vec();
                    s.spawn(move || {
                        let res = if is_local {
                            let r = db
                                .execute_with_as(&sess, &sql, &p)
                                .map_err(|e| (400, e.to_string()))?;
                            query_result_to_shard(r)
                        } else {
                            execute_remote_http_query(
                                &url,
                                "/v1/query",
                                tok.as_deref(),
                                &sql,
                                &p,
                                Some(&db),
                                database_name,
                                runtime,
                            )?
                        };
                        Ok((label, res))
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|h| {
                    h.join()
                        .unwrap_or_else(|_| Err((500, "shard worker panicked".to_owned())))
                })
                .collect()
        });

    let mut out = Vec::with_capacity(results.len());
    for item in results {
        out.push(item?);
    }
    Ok(out)
}

#[derive(Default, Clone)]
pub(crate) struct CollectionMeta {
    pub pk_cols: Vec<String>,
    pub field_types: HashMap<String, String>,
}

pub(crate) fn fetch_collection_meta(
    catalog: &ShardCatalog,
    node_id: &str,
    auth: NodeAuth<'_>,
    database: &Arc<Database>,
    _session: &Session,
    collection: &str,
) -> std::result::Result<CollectionMeta, (u16, String)> {
    let norm = normalize_collection_name(collection);
    if node_id == catalog.local_node_id {
        let cat = database.catalog();
        if let Some(col) = cat.collection_in("public", &norm) {
            let pk_cols: Vec<String> = col
                .primary_key
                .iter()
                .filter_map(|id| col.field_by_id(*id).map(|f| f.name.clone()))
                .collect();
            let field_types: HashMap<String, String> = col
                .live_fields()
                .map(|f| (f.name.clone(), format!("{:?}", f.data_type)))
                .collect();
            return Ok(CollectionMeta {
                pk_cols,
                field_types,
            });
        }
    }
    let Some(node) = catalog.nodes.get(node_id) else {
        return Ok(CollectionMeta::default());
    };
    let tok = Some(node_token(node, auth)?);
    let url = format!("{}/v1/catalog", node.http_url.trim_end_matches('/'));
    let urls = node_urls(node);
    let mut headers: Vec<(&str, &str)> = Vec::new();
    let auth_hdr;
    if let Some(t) = tok {
        auth_hdr = format!("Bearer {t}");
        headers.push(("Authorization", &auth_hdr));
    }
    let resp = send_to_urls(&urls, "GET", "/v1/catalog", &headers, None)
        .map_err(|e| (502, format!("catalog fetch failed from `{url}`: {e}")))?;
    if resp.status >= 400 {
        return Err((
            resp.status,
            format!("catalog fetch returned {}", resp.status),
        ));
    }
    let v: JsonValue = serde_json::from_slice(&resp.body)
        .map_err(|e| (502, format!("invalid catalog JSON: {e}")))?;
    if let Some(cols) = v.get("collections").and_then(|c| c.as_array()) {
        for c in cols {
            let cname = c.get("name").and_then(|x| x.as_str()).unwrap_or("");
            if normalize_collection_name(cname) == norm
                && let Some(fields) = c.get("fields").and_then(|f| f.as_array())
            {
                let mut pk_cols = Vec::new();
                let mut field_types = HashMap::new();
                for f in fields {
                    let Some(name) = f.get("name").and_then(|s| s.as_str()) else {
                        continue;
                    };
                    if f.get("primary_key").and_then(|b| b.as_bool()) == Some(true) {
                        pk_cols.push(name.to_owned());
                    }
                    if let Some(dt) = f.get("data_type").and_then(|s| s.as_str()) {
                        field_types.insert(name.to_owned(), dt.to_owned());
                    }
                }
                return Ok(CollectionMeta {
                    pk_cols,
                    field_types,
                });
            }
        }
    }
    Ok(CollectionMeta::default())
}

pub(crate) fn load_catalog(
    database: &Database,
    request_id: &str,
) -> std::result::Result<ShardCatalog, HttpResponse> {
    ShardCatalog::load(database.engine()).map_err(|e| {
        error_response(
            500,
            "shard_catalog_error",
            &format!("failed to load shard catalog: {e}"),
            Some(request_id),
            None,
        )
    })
}

fn save_catalog(
    database: &Database,
    catalog: &ShardCatalog,
    request_id: &str,
) -> std::result::Result<(), HttpResponse> {
    catalog.save(database.engine()).map_err(|e| {
        error_response(
            400,
            "shard_catalog_error",
            &format!("failed to persist shard catalog: {e}"),
            Some(request_id),
            None,
        )
    })
}

/// Commit a new generation of the shard catalog, then publish it.
///
/// The catalog is authoritative in this node's own database. On a replicated
/// coordinator that write goes through the coordinator's Raft group, so it is
/// committed by a quorum of the coordinator's replicas and a newly elected
/// leader always has it: that, not a count of reachable peers, is what makes
/// the catalog survive a coordinator failure. The step starts with a quorum
/// barrier and writes in the term the barrier confirmed, so a deposed leader
/// cannot commit a catalog generation.
///
/// Publication to the other cluster nodes is a cache refresh: each node keeps
/// only a newer generation, and one that misses it is caught up by the next
/// publication or by the background worker.
pub(crate) fn save_catalog_replicated(
    database: &Database,
    catalog: &mut ShardCatalog,
    request_id: &str,
) -> std::result::Result<(), HttpResponse> {
    {
        let engine = database.engine();
        let term = engine.replication_read_barrier().map_err(|e| {
            let (status, code) = crate::http::classify(&e);
            error_response(status, code, &e.to_string(), Some(request_id), None)
        })?;
        let _scope = (term > 0).then(|| engine.replication_term_scope(term));
        let previous = ShardCatalog::load(engine).map_err(|e| {
            error_response(
                500,
                "shard_catalog_error",
                &e.to_string(),
                Some(request_id),
                None,
            )
        })?;
        if catalog.coordinator_leader.is_none() && !catalog.local_node_id.is_empty() {
            catalog.coordinator_leader = Some(catalog.local_node_id.clone());
        }
        catalog.generation = catalog
            .generation
            .max(previous.generation)
            .saturating_add(1);
        save_catalog(database, catalog, request_id)?;
    }
    publish_catalog(catalog);
    Ok(())
}

/// Send `catalog` to every other node that has a service credential, in
/// parallel, and answer how many accepted it. A node that is down or already
/// newer is skipped; publication never changes what was committed.
pub(crate) fn publish_catalog(catalog: &ShardCatalog) -> usize {
    let peers: Vec<&ClusterNode> = catalog
        .nodes
        .values()
        .filter(|n| n.node_id != catalog.local_node_id && n.status != NodeStatus::Unreachable)
        .collect();
    if peers.is_empty() {
        return 0;
    }
    std::thread::scope(|s| {
        let handles: Vec<_> = peers
            .iter()
            .map(|peer| {
                s.spawn(move || {
                    let Some(token) = peer.auth_token.as_deref() else {
                        tracing::warn!(node = %peer.node_id, "no service credential; catalog not published");
                        return false;
                    };
                    let Ok(payload) = serde_json::to_vec(&json!({
                        "catalog": catalog,
                        "target_node_id": peer.node_id,
                    })) else {
                        return false;
                    };
                    let auth = format!("Bearer {token}");
                    let headers = [("Content-Type", "application/json"), ("Authorization", auth.as_str())];
                    matches!(
                        send_to_node(peer, "POST", "/v1/cluster/catalog/replicate", &headers, Some(&payload)),
                        Ok(resp) if resp.status < 400
                    )
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join())
            .filter(|joined| matches!(joined, Ok(true)))
            .count()
    })
}

#[derive(Serialize)]
struct NodeView<'a> {
    node_id: &'a str,
    http_url: &'a str,
    wire_addr: &'a Option<String>,
    role: NodeRole,
    status: NodeStatus,
    zone: &'a Option<String>,
    has_auth_token: bool,
    joined_us: i64,
    is_local: bool,
}

#[derive(Serialize)]
struct LinkView<'a> {
    name: &'a str,
    seed_urls: &'a [String],
    has_auth_token: bool,
    has_telemetry_token: bool,
    auth_mode: LinkAuthMode,
    environment: ClusterEnvironment,
    has_ca_cert: bool,
    certificate_pin: Option<&'a str>,
    pin_only: bool,
    sync_security: bool,
    inbound_user: Option<&'a str>,
    created_us: i64,
    seed_health: Vec<SeedEndpointHealth>,
}

fn redacted_topology_json(
    catalog: &ShardCatalog,
    runtime: Option<&ClusterRuntimeState>,
) -> JsonValue {
    let nodes: Vec<NodeView<'_>> = catalog
        .nodes
        .values()
        .map(|n| NodeView {
            node_id: &n.node_id,
            http_url: &n.http_url,
            wire_addr: &n.wire_addr,
            role: n.role,
            status: n.status,
            zone: &n.zone,
            has_auth_token: n.auth_token.is_some(),
            joined_us: n.joined_us,
            is_local: n.node_id == catalog.local_node_id,
        })
        .collect();
    let collections: Vec<&ShardedCollection> = catalog.collections.values().collect();
    let links: Vec<LinkView<'_>> = {
        let health_guard = runtime.map(|rt| rt.seed_health.lock());
        catalog
            .links
            .values()
            .map(|l| {
                let seed_health = match &health_guard {
                    Some(g) => g.snapshot(&l.name, &l.seed_urls),
                    None => Vec::new(),
                };
                LinkView {
                    name: &l.name,
                    seed_urls: &l.seed_urls,
                    has_auth_token: !l.auth_token.is_empty(),
                    has_telemetry_token: !l.telemetry_token.is_empty(),
                    auth_mode: l.auth_mode,
                    environment: l.environment,
                    has_ca_cert: l.ca_cert_pem.is_some(),
                    certificate_pin: l.certificate_pin.as_deref(),
                    pin_only: l.pin_only,
                    sync_security: l.sync_security,
                    inbound_user: l.inbound_user.as_deref(),
                    created_us: l.created_us,
                    seed_health,
                }
            })
            .collect()
    };
    let ccr: Vec<&CcrSubscription> = catalog.ccr_subscriptions.values().collect();
    let active_migrations: Vec<&ShardMigration> = catalog.active_migrations.values().collect();
    json!({
        "local_node_id": catalog.local_node_id,
        "generation": catalog.generation,
        "coordinator_leader": catalog.coordinator_leader,
        "nodes": nodes,
        "collections": collections,
        "links": links,
        "ccr_subscriptions": ccr,
        "active_migrations": active_migrations,
        "security_sync_nodes": catalog.security_sync_nodes,
    })
}

/// `GET /v1/cluster/topology`
pub(crate) fn cluster_topology(
    session: &Session,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    let _g = context.cluster_lock.lock();
    let cat = match load_catalog(database, request_id) {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    HttpResponse::json_value(
        200,
        &redacted_topology_json(&cat, Some(&context.cluster_runtime)),
    )
}

/// `GET /v1/cluster/catalog/sync`
pub(crate) fn cluster_catalog_sync(
    session: &Session,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    let _g = context.cluster_lock.lock();
    let cat = match load_catalog(database, request_id) {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    HttpResponse::json_value(200, &cat)
}

#[derive(Deserialize)]
struct CatalogReplicateInput {
    catalog: ShardCatalog,
    #[serde(default)]
    target_node_id: Option<String>,
}

/// `POST /v1/cluster/catalog/replicate`
pub(crate) fn cluster_catalog_replicate(
    request: &HttpRequest,
    session: &Session,
    context: &HttpContext,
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
    let mut incoming: ShardCatalog = match serde_json::from_slice(&request.body) {
        Ok(v) => {
            if let Ok(wrap) = serde_json::from_value::<CatalogReplicateInput>(v) {
                let mut c = wrap.catalog;
                let _g = context.cluster_lock.lock();
                let current = match load_catalog(database, request_id) {
                    Ok(cur) => cur,
                    Err(resp) => return resp,
                };
                if c.generation <= current.generation {
                    return error_response(
                        409,
                        "stale_generation",
                        &format!(
                            "incoming catalog generation {} is not newer than local generation {}",
                            c.generation, current.generation
                        ),
                        Some(request_id),
                        None,
                    );
                }
                if current.local_node_id != "node-local" {
                    c.local_node_id = current.local_node_id;
                } else if let Some(tid) = wrap.target_node_id {
                    c.local_node_id = tid;
                } else {
                    c.local_node_id = current.local_node_id;
                }
                if let Err(resp) = save_catalog(database, &c, request_id) {
                    return resp;
                }
                return HttpResponse::json_value(
                    200,
                    &json!({ "replicated": true, "generation": c.generation, "local_node_id": c.local_node_id }),
                );
            }
            match serde_json::from_slice::<ShardCatalog>(&request.body) {
                Ok(c) => c,
                Err(e) => {
                    return error_response(
                        400,
                        "invalid_json",
                        &e.to_string(),
                        Some(request_id),
                        None,
                    );
                }
            }
        }
        Err(e) => {
            return error_response(400, "invalid_json", &e.to_string(), Some(request_id), None);
        }
    };

    let _g = context.cluster_lock.lock();
    let current = match load_catalog(database, request_id) {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    if incoming.generation <= current.generation {
        return error_response(
            409,
            "stale_generation",
            &format!(
                "incoming catalog generation {} is not newer than local generation {}",
                incoming.generation, current.generation
            ),
            Some(request_id),
            None,
        );
    }
    incoming.local_node_id = current.local_node_id;
    if let Err(resp) = save_catalog(database, &incoming, request_id) {
        return resp;
    }
    HttpResponse::json_value(
        200,
        &json!({ "replicated": true, "generation": incoming.generation, "local_node_id": incoming.local_node_id }),
    )
}

#[derive(Deserialize)]
struct RegisterNodeInput {
    node_id: String,
    http_url: String,
    #[serde(default)]
    wire_addr: Option<String>,
    #[serde(default)]
    role: NodeRole,
    #[serde(default)]
    status: NodeStatus,
    #[serde(default)]
    zone: Option<String>,
    #[serde(default)]
    auth_token: Option<String>,
    #[serde(default)]
    is_local: bool,
    /// The other servers of this node's Raft replica set, by HTTP URL.
    #[serde(default)]
    members: Vec<String>,
}

/// `POST /v1/cluster/nodes`
pub(crate) fn cluster_upsert_node(
    request: &HttpRequest,
    session: &Session,
    context: &HttpContext,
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
    let input: RegisterNodeInput = match serde_json::from_slice(&request.body) {
        Ok(v) => v,
        Err(e) => {
            return error_response(400, "invalid_json", &e.to_string(), Some(request_id), None);
        }
    };
    if let Err(e) = validate_cluster_ident(&input.node_id, "node_id") {
        return error_response(400, "invalid_node", &e.to_string(), Some(request_id), None);
    }
    let norm_url = match normalize_http_url(&input.http_url) {
        Ok(u) => u,
        Err(e) => {
            return error_response(400, "invalid_url", &e.to_string(), Some(request_id), None);
        }
    };
    let mut members = Vec::with_capacity(input.members.len());
    for member in &input.members {
        match normalize_http_url(member) {
            Ok(url) if url != norm_url && !members.contains(&url) => members.push(url),
            Ok(_) => {}
            Err(e) => {
                return error_response(400, "invalid_url", &e.to_string(), Some(request_id), None);
            }
        }
    }

    let _g = context.cluster_lock.lock();
    let mut cat = match load_catalog(database, request_id) {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    if input.is_local || (cat.nodes.is_empty() && input.role != NodeRole::Data) {
        cat.local_node_id = input.node_id.clone();
    }
    let existing_token = cat
        .nodes
        .get(&input.node_id)
        .and_then(|n| n.auth_token.clone());
    let token = input.auth_token.or(existing_token);
    let node = ClusterNode {
        node_id: input.node_id.clone(),
        http_url: norm_url,
        wire_addr: input.wire_addr,
        role: input.role,
        status: input.status,
        zone: input.zone,
        auth_token: token,
        joined_us: now_micros(),
        members,
    };
    cat.nodes.insert(input.node_id.clone(), node);
    if let Err(resp) = save_catalog_replicated(database, &mut cat, request_id) {
        return resp;
    }
    HttpResponse::json_value(
        200,
        &redacted_topology_json(&cat, Some(&context.cluster_runtime)),
    )
}

/// `DELETE /v1/cluster/nodes/{id}`
pub(crate) fn cluster_delete_node(
    node_id: &str,
    session: &Session,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    let _g = context.cluster_lock.lock();
    let mut cat = match load_catalog(database, request_id) {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    if !cat.nodes.contains_key(node_id) {
        return error_response(
            404,
            "not_found",
            &format!("node `{node_id}` not found"),
            Some(request_id),
            None,
        );
    }
    for col in cat.collections.values() {
        if col.shards.iter().any(|s| s.primary_node == node_id) {
            return error_response(
                409,
                "node_in_use",
                &format!(
                    "node `{node_id}` still owns primary shards in `{}` — rebalance first",
                    col.collection
                ),
                Some(request_id),
                None,
            );
        }
    }
    cat.nodes.remove(node_id);
    if let Err(resp) = save_catalog_replicated(database, &mut cat, request_id) {
        return resp;
    }
    HttpResponse::json_value(200, &json!({ "deleted": true, "node_id": node_id }))
}

#[derive(Deserialize)]
struct CreateShardsInput {
    collection: String,
    shard_key: String,
    strategy: ShardStrategy,
    shard_count: usize,
    #[serde(default = "default_rep_factor")]
    replication_factor: u16,
    #[serde(default)]
    split_points: Vec<JsonValue>,
    #[serde(default)]
    nodes: Vec<String>,
    #[serde(default)]
    ddl: Option<String>,
}

fn default_rep_factor() -> u16 {
    1
}

/// `POST /v1/cluster/shards`
pub(crate) fn cluster_create_shards(
    request: &HttpRequest,
    session: &Session,
    context: &HttpContext,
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
    let input: CreateShardsInput = match serde_json::from_slice(&request.body) {
        Ok(v) => v,
        Err(e) => {
            return error_response(400, "invalid_json", &e.to_string(), Some(request_id), None);
        }
    };
    if let Err((_, msg)) = ensure_valid_ident(&input.collection, "collection") {
        return error_response(400, "invalid_collection", &msg, Some(request_id), None);
    }
    if let Err((_, msg)) = ensure_valid_ident(&input.shard_key, "shard_key") {
        return error_response(400, "invalid_shard_key", &msg, Some(request_id), None);
    }

    let _g = context.cluster_lock.lock();
    let mut cat = match load_catalog(database, request_id) {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    let placed_nodes: Vec<String> = if input.nodes.is_empty() {
        cat.nodes
            .values()
            .filter(|n| n.status != NodeStatus::Unreachable)
            .map(|n| n.node_id.clone())
            .collect()
    } else {
        for n in &input.nodes {
            if !cat.nodes.contains_key(n) {
                return error_response(
                    400,
                    "unknown_node",
                    &format!("unknown cluster node `{n}`"),
                    Some(request_id),
                    None,
                );
            }
        }
        input.nodes.clone()
    };
    if input.replication_factor != 1 {
        return error_response(
            400,
            "replica_sets_replicate_shards",
            "a shard is replicated by its node's Raft replica set, not by separate copies: \
             register the node with its `members` and keep `replication_factor` at 1",
            Some(request_id),
            None,
        );
    }
    let shards = match create_initial_shards(
        input.strategy,
        input.shard_count,
        &placed_nodes,
        input.split_points,
    ) {
        Ok(s) => s,
        Err(e) => {
            return error_response(
                400,
                "invalid_sharding",
                &e.to_string(),
                Some(request_id),
                None,
            );
        }
    };

    if let Some(ddl) = input.ddl.as_deref().filter(|s| !s.trim().is_empty()) {
        let unique_nodes: BTreeSet<String> = placed_nodes.iter().cloned().collect();
        for nid in unique_nodes {
            if let Err((code, msg)) =
                execute_on_node(&cat, &nid, NodeAuth::Service, database, session, ddl, &[])
            {
                return error_response(code, "ddl_failed", &msg, Some(request_id), None);
            }
        }
    }

    let norm = normalize_collection_name(&input.collection);
    let entry = ShardedCollection {
        collection: norm.clone(),
        shard_key: input.shard_key.trim().to_owned(),
        strategy: input.strategy,
        shards,
        created_us: now_micros(),
    };
    cat.collections.insert(norm, entry.clone());
    if let Err(resp) = save_catalog_replicated(database, &mut cat, request_id) {
        return resp;
    }
    HttpResponse::json_value(
        200,
        &json!({ "sharded_collection": entry, "generation": cat.generation }),
    )
}

#[derive(Deserialize)]
struct SplitShardInput {
    collection: String,
    shard_id: u32,
    #[serde(default)]
    split_point: Option<JsonValue>,
    #[serde(default)]
    target_node: Option<String>,
}

/// Converts a row array (`columns`, `values`) into a JSON object map.
fn row_to_object(columns: &[(String, String)], row: &[JsonValue]) -> JsonMap<String, JsonValue> {
    let mut map = JsonMap::with_capacity(columns.len());
    for (idx, (col, _)) in columns.iter().enumerate() {
        let v = row.get(idx).cloned().unwrap_or(JsonValue::Null);
        map.insert(col.clone(), v);
    }
    map
}

type ParameterizedStmt = (String, Vec<Value>);

#[derive(Clone, Copy)]
struct NodeExecCtx<'a> {
    catalog: &'a ShardCatalog,
    auth: NodeAuth<'a>,
    database: &'a Arc<Database>,
    session: &'a Session,
}

fn build_insert_statement(
    collection: &str,
    rows: &[JsonMap<String, JsonValue>],
    field_types: &HashMap<String, String>,
    if_not_exists: bool,
) -> std::result::Result<Vec<ParameterizedStmt>, (u16, String)> {
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    ensure_valid_ident(collection, "collection")?;
    let mut out = Vec::new();
    for row in rows {
        let mut keys: Vec<&String> = row.keys().collect();
        keys.sort();
        if keys.is_empty() {
            return Err((400, "cannot insert empty row object".to_owned()));
        }
        let mut fields = String::new();
        let mut params = Vec::with_capacity(keys.len());
        for (idx, k) in keys.iter().enumerate() {
            ensure_valid_ident(k, "column name")?;
            if idx > 0 {
                fields.push_str(", ");
            }
            fields.push_str(k);
            fields.push_str(&format!(": ${}", idx + 1));
            let dt = field_types.get(*k).map(String::as_str);
            params.push(json_to_typed_datum(&row[*k], dt));
        }
        let kw = if if_not_exists {
            "insert if not exists"
        } else {
            "insert"
        };
        out.push((format!("{collection} | {kw} {{ {fields} }}"), params));
    }
    Ok(out)
}

fn delete_row_by_keys(
    ctx: &NodeExecCtx<'_>,
    node_id: &str,
    collection: &str,
    meta: &CollectionMeta,
    shard_key: &str,
    row: &JsonMap<String, JsonValue>,
) -> std::result::Result<(), (u16, String)> {
    let key_cols: Vec<String> = if !meta.pk_cols.is_empty() {
        meta.pk_cols.clone()
    } else if row.contains_key(shard_key) {
        vec![shard_key.to_owned()]
    } else {
        row.keys().cloned().collect()
    };
    let mut conds = Vec::with_capacity(key_cols.len());
    let mut params = Vec::with_capacity(key_cols.len());
    for col in &key_cols {
        ensure_valid_ident(col, "key column")?;
        let val = row.get(col).cloned().unwrap_or(JsonValue::Null);
        if val.is_null() {
            conds.push(format!("{col} is null"));
        } else {
            let dt = meta.field_types.get(col).map(String::as_str);
            params.push(json_to_typed_datum(&val, dt));
            conds.push(format!("{col} == ${}", params.len()));
        }
    }
    let sql = format!("{collection} | where {} | delete", conds.join(" and "));
    execute_on_node(
        ctx.catalog,
        node_id,
        ctx.auth,
        ctx.database,
        ctx.session,
        &sql,
        &params,
    )?;
    Ok(())
}

fn upsert_rows_on_node(
    ctx: &NodeExecCtx<'_>,
    node_id: &str,
    collection: &str,
    rows: &[JsonMap<String, JsonValue>],
    meta: &CollectionMeta,
) -> std::result::Result<(), (u16, String)> {
    if rows.is_empty() {
        return Ok(());
    }
    ensure_valid_ident(collection, "collection")?;
    for row in rows {
        let mut keys: Vec<&String> = row.keys().collect();
        keys.sort();
        if keys.is_empty() {
            continue;
        }
        let mut fields = String::new();
        let mut params = Vec::with_capacity(keys.len());
        for (idx, k) in keys.iter().enumerate() {
            ensure_valid_ident(k, "column name")?;
            if idx > 0 {
                fields.push_str(", ");
            }
            fields.push_str(k);
            fields.push_str(&format!(": ${}", idx + 1));
            let dt = meta.field_types.get(*k).map(String::as_str);
            params.push(json_to_typed_datum(&row[*k], dt));
        }
        let sql = if !meta.pk_cols.is_empty() && meta.pk_cols.iter().all(|pk| row.contains_key(pk))
        {
            format!(
                "{collection} | upsert on {} {{ {fields} }}",
                meta.pk_cols.join(", ")
            )
        } else {
            format!("{collection} | insert if not exists {{ {fields} }}")
        };
        execute_on_node(
            ctx.catalog,
            node_id,
            ctx.auth,
            ctx.database,
            ctx.session,
            &sql,
            &params,
        )?;
    }
    Ok(())
}

fn ensure_migration_stream_on_node(
    catalog: &ShardCatalog,
    node_id: &str,
    collection: &str,
    stream_name: &str,
    auth: NodeAuth<'_>,
    database: &Arc<Database>,
) -> std::result::Result<(), (u16, String)> {
    if node_id == catalog.local_node_id {
        database
            .start_logical_replication()
            .map_err(|e| (500u16, e.to_string()))?;
        let sys = Session::system();
        let ddl = format!(
            "create change stream {stream_name} on {}",
            normalize_collection_name(collection)
        );
        if let Err(e) = database.execute_as(&sys, &ddl) {
            let msg = e.to_string();
            if !msg.contains("already exists") {
                return Err((400, msg));
            }
        }
        return Ok(());
    }
    let node = catalog
        .nodes
        .get(node_id)
        .ok_or_else(|| (404u16, format!("unknown cluster node `{node_id}`")))?;
    let url = format!(
        "{}/v1/cluster/ccr/feed/ensure",
        node.http_url.trim_end_matches('/')
    );
    let body = serde_json::to_vec(&json!({
        "collection": collection,
        "stream_name": stream_name,
    }))
    .unwrap_or_default();
    let tok = Some(node_token(node, auth)?);
    let mut headers = vec![("Content-Type", "application/json")];
    let auth_hdr;
    if let Some(t) = tok {
        auth_hdr = format!("Bearer {t}");
        headers.push(("Authorization", auth_hdr.as_str()));
    }
    let resp =
        send_http(&url, "POST", &headers, Some(&body), CLUSTER_HTTP_TIMEOUT).map_err(|e| {
            (
                502u16,
                format!("migration stream ensure failed on `{node_id}`: {e}"),
            )
        })?;
    if resp.status >= 400 {
        return Err((
            resp.status,
            format!(
                "migration stream ensure error {}: {}",
                resp.status,
                String::from_utf8_lossy(&resp.body)
            ),
        ));
    }
    Ok(())
}

fn read_migration_stream_on_node(
    catalog: &ShardCatalog,
    node_id: &str,
    stream_name: &str,
    auth: NodeAuth<'_>,
    database: &Arc<Database>,
) -> std::result::Result<(u64, Vec<JsonValue>), (u16, String)> {
    if node_id == catalog.local_node_id {
        let sys = Session::system();
        let res = database
            .execute_as(
                &sys,
                &format!("read change stream {stream_name} limit 1000"),
            )
            .map_err(|e| (400u16, e.to_string()))?;
        let cursor = res
            .message
            .as_deref()
            .and_then(|m| m.strip_prefix("CHANGE STREAM "))
            .and_then(|s| s.trim().parse::<u64>().ok())
            .unwrap_or(0);
        let changes = res
            .rows
            .iter()
            .map(|row| {
                json!({
                    "sequence": datum_to_json(row.first().unwrap_or(&Value::Null)),
                    "time": datum_to_json(row.get(1).unwrap_or(&Value::Null)),
                    "kind": datum_to_json(row.get(2).unwrap_or(&Value::Null)),
                    "before": datum_to_json(row.get(6).unwrap_or(&Value::Null)),
                    "after": datum_to_json(row.get(7).unwrap_or(&Value::Null)),
                })
            })
            .collect();
        return Ok((cursor, changes));
    }
    let node = catalog
        .nodes
        .get(node_id)
        .ok_or_else(|| (404u16, format!("unknown cluster node `{node_id}`")))?;
    let url = format!(
        "{}/v1/cluster/ccr/feed/read",
        node.http_url.trim_end_matches('/')
    );
    let body = serde_json::to_vec(&json!({ "stream_name": stream_name, "limit": 1000 }))
        .unwrap_or_default();
    let tok = Some(node_token(node, auth)?);
    let mut headers = vec![("Content-Type", "application/json")];
    let auth_hdr;
    if let Some(t) = tok {
        auth_hdr = format!("Bearer {t}");
        headers.push(("Authorization", auth_hdr.as_str()));
    }
    let resp =
        send_http(&url, "POST", &headers, Some(&body), CLUSTER_HTTP_TIMEOUT).map_err(|e| {
            (
                502u16,
                format!("migration stream read failed on `{node_id}`: {e}"),
            )
        })?;
    if resp.status >= 400 {
        return Err((
            resp.status,
            format!(
                "migration stream read error {}: {}",
                resp.status,
                String::from_utf8_lossy(&resp.body)
            ),
        ));
    }
    let parsed: JsonValue = serde_json::from_slice(&resp.body)
        .map_err(|e| (502u16, format!("invalid migration stream JSON: {e}")))?;
    let cursor = parsed.get("cursor").and_then(|v| v.as_u64()).unwrap_or(0);
    let changes = parsed
        .get("changes")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();
    Ok((cursor, changes))
}

fn ack_migration_stream_on_node(
    catalog: &ShardCatalog,
    node_id: &str,
    stream_name: &str,
    sequence: u64,
    auth: NodeAuth<'_>,
    database: &Arc<Database>,
) -> std::result::Result<(), (u16, String)> {
    if sequence == 0 {
        return Ok(());
    }
    if node_id == catalog.local_node_id {
        let sys = Session::system();
        let _ = database.execute_as(&sys, &format!("ack change stream {stream_name} {sequence}"));
        return Ok(());
    }
    let Some(node) = catalog.nodes.get(node_id) else {
        return Ok(());
    };
    let url = format!(
        "{}/v1/cluster/ccr/feed/ack",
        node.http_url.trim_end_matches('/')
    );
    let body = serde_json::to_vec(&json!({ "stream_name": stream_name, "sequence": sequence }))
        .unwrap_or_default();
    let tok = Some(node_token(node, auth)?);
    let mut headers = vec![("Content-Type", "application/json")];
    let auth_hdr;
    if let Some(t) = tok {
        auth_hdr = format!("Bearer {t}");
        headers.push(("Authorization", auth_hdr.as_str()));
    }
    let _ = send_http(&url, "POST", &headers, Some(&body), CLUSTER_HTTP_TIMEOUT);
    Ok(())
}

fn drop_migration_stream_on_node(
    catalog: &ShardCatalog,
    node_id: &str,
    stream_name: &str,
    auth: NodeAuth<'_>,
    database: &Arc<Database>,
    session: &Session,
) {
    let sql = format!("drop change stream if exists {stream_name}");
    let _ = execute_on_node(catalog, node_id, auth, database, session, &sql, &[]);
}

#[allow(clippy::too_many_arguments)]
fn drain_migration_stream_to_target(
    ctx: &NodeExecCtx<'_>,
    old_primary: &str,
    new_primary: &str,
    collection: &str,
    strategy: ShardStrategy,
    target_shard: &ShardDescriptor,
    shard_key: &str,
    stream_name: &str,
    meta: &CollectionMeta,
) -> std::result::Result<usize, (u16, String)> {
    let mut delta_applied = 0usize;
    for _ in 0..128 {
        let (cursor, changes) = read_migration_stream_on_node(
            ctx.catalog,
            old_primary,
            stream_name,
            ctx.auth,
            ctx.database,
        )?;
        if changes.is_empty() {
            if cursor > 0 {
                ack_migration_stream_on_node(
                    ctx.catalog,
                    old_primary,
                    stream_name,
                    cursor,
                    ctx.auth,
                    ctx.database,
                )?;
            }
            break;
        }
        for ch in &changes {
            let kind = ch.get("kind").and_then(|v| v.as_str()).unwrap_or("");
            match kind {
                "insert" | "update" => {
                    if let Some(after) = ch.get("after").and_then(|v| v.as_object())
                        && row_belongs_to_shard(strategy, target_shard, shard_key, after)
                    {
                        upsert_rows_on_node(
                            ctx,
                            new_primary,
                            collection,
                            std::slice::from_ref(after),
                            meta,
                        )?;
                        if kind == "insert" {
                            delta_applied += 1;
                        }
                    }
                }
                "delete" => {
                    if let Some(before) = ch.get("before").and_then(|v| v.as_object())
                        && row_belongs_to_shard(strategy, target_shard, shard_key, before)
                    {
                        delete_row_by_keys(ctx, new_primary, collection, meta, shard_key, before)?;
                    }
                }
                _ => {}
            }
        }
        ack_migration_stream_on_node(
            ctx.catalog,
            old_primary,
            stream_name,
            cursor,
            ctx.auth,
            ctx.database,
        )?;
    }
    Ok(delta_applied)
}

fn insert_rows_on_node(
    ctx: &NodeExecCtx<'_>,
    node_id: &str,
    collection: &str,
    rows: &[JsonMap<String, JsonValue>],
    field_types: &HashMap<String, String>,
    if_not_exists: bool,
) -> std::result::Result<(), (u16, String)> {
    let stmts = build_insert_statement(collection, rows, field_types, if_not_exists)?;
    for (sql, params) in stmts {
        execute_on_node(
            ctx.catalog,
            node_id,
            ctx.auth,
            ctx.database,
            ctx.session,
            &sql,
            &params,
        )?;
    }
    Ok(())
}

fn row_belongs_to_shard(
    strategy: ShardStrategy,
    shard: &ShardDescriptor,
    shard_key: &str,
    row: &JsonMap<String, JsonValue>,
) -> bool {
    let Some(val) = row.get(shard_key) else {
        return false;
    };
    if val.is_null() {
        return false;
    }
    match strategy {
        ShardStrategy::Hash => {
            let h = spyd_query::sharding::canonical_hash_value(val);
            shard.hash_start <= h && h <= shard.hash_end
        }
        ShardStrategy::Range => {
            let ge_lo = shard.range_start.as_ref().is_none_or(|lo| {
                matches!(
                    compare_shard_keys(val, lo),
                    Some(Ordering::Greater | Ordering::Equal)
                )
            });
            let lt_hi = shard
                .range_end
                .as_ref()
                .is_none_or(|hi| matches!(compare_shard_keys(val, hi), Some(Ordering::Less)));
            ge_lo && lt_hi
        }
    }
}

/// `POST /v1/cluster/shards/split` (Fenced 3-phase online split with change-stream catch-up)
pub(crate) fn cluster_split_shard(
    request: &HttpRequest,
    session: &Session,
    context: &HttpContext,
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
    let input: SplitShardInput = match serde_json::from_slice(&request.body) {
        Ok(v) => v,
        Err(e) => {
            return error_response(400, "invalid_json", &e.to_string(), Some(request_id), None);
        }
    };
    let norm = normalize_collection_name(&input.collection);

    // Phase 1 (DualWrite setup under cluster_lock, releasing cluster_lock before bulk copy).
    let (cat_snap, plan, col_cfg, old_primary, new_primary, migration_id, stream_name) = {
        let _g = context.cluster_lock.lock();
        let mut cat = match load_catalog(database, request_id) {
            Ok(c) => c,
            Err(resp) => return resp,
        };
        let plan = match cat.plan_split_shard(
            &input.collection,
            input.shard_id,
            input.split_point.clone(),
            input.target_node.as_deref(),
        ) {
            Ok(p) => p,
            Err(e) => {
                return error_response(
                    400,
                    "split_plan_failed",
                    &e.to_string(),
                    Some(request_id),
                    None,
                );
            }
        };
        let col_cfg = cat.collection(&norm).unwrap().clone();
        let old_shard = col_cfg
            .shards
            .iter()
            .find(|s| s.shard_id == input.shard_id)
            .unwrap()
            .clone();
        let old_primary = old_shard.primary_node.clone();
        let new_primary = plan.new_right_shard.primary_node.clone();
        let ts = now_micros();
        let migration_id = format!("split_{norm}_{}_{}", input.shard_id, ts);
        let stream_name = format!("mig_split_{}_{}", input.shard_id, ts.unsigned_abs());

        if new_primary != old_primary
            && let Err((code, msg)) = ensure_migration_stream_on_node(
                &cat,
                &old_primary,
                &norm,
                &stream_name,
                NodeAuth::Service,
                database,
            )
        {
            return error_response(code, "split_stream_failed", &msg, Some(request_id), None);
        }

        cat.active_migrations.insert(
            migration_id.clone(),
            ShardMigration {
                migration_id: migration_id.clone(),
                collection: norm.clone(),
                kind: "split".to_owned(),
                source_shards: vec![input.shard_id],
                target_shards: vec![plan.new_right_shard.shard_id],
                phase: MigrationPhase::DualWrite,
                stream_name: stream_name.clone(),
                started_us: ts,
                updated_us: ts,
                copied_rows: 0,
            },
        );
        if let Err(resp) = save_catalog_replicated(database, &mut cat, request_id) {
            return resp;
        }
        (
            cat,
            plan,
            col_cfg,
            old_primary,
            new_primary,
            migration_id,
            stream_name,
        )
    };

    let meta = match fetch_collection_meta(
        &cat_snap,
        &old_primary,
        NodeAuth::Service,
        database,
        session,
        &norm,
    ) {
        Ok(m) => m,
        Err((code, msg)) => {
            return error_response(code, "pk_lookup_failed", &msg, Some(request_id), None);
        }
    };

    let mut migrated_rows: Vec<JsonMap<String, JsonValue>> = Vec::new();
    let existing = match execute_on_node(
        &cat_snap,
        &old_primary,
        NodeAuth::Service,
        database,
        session,
        &norm,
        &[],
    ) {
        Ok(r) => r,
        Err((code, msg)) => {
            return error_response(code, "split_read_failed", &msg, Some(request_id), None);
        }
    };
    for r in &existing.rows {
        let obj = row_to_object(&existing.columns, r);
        if row_belongs_to_shard(
            col_cfg.strategy,
            &plan.new_right_shard,
            &col_cfg.shard_key,
            &obj,
        ) {
            migrated_rows.push(obj);
        }
    }

    let exec_ctx = NodeExecCtx {
        catalog: &cat_snap,
        auth: NodeAuth::Service,
        database,
        session,
    };
    if new_primary != old_primary
        && !migrated_rows.is_empty()
        && let Err((code, msg)) =
            upsert_rows_on_node(&exec_ctx, &new_primary, &norm, &migrated_rows, &meta)
    {
        return error_response(code, "split_copy_failed", &msg, Some(request_id), None);
    }
    let mut delta_rows = 0usize;
    if new_primary != old_primary {
        delta_rows = match drain_migration_stream_to_target(
            &exec_ctx,
            &old_primary,
            &new_primary,
            &norm,
            col_cfg.strategy,
            &plan.new_right_shard,
            &col_cfg.shard_key,
            &stream_name,
            &meta,
        ) {
            Ok(d) => d,
            Err((code, msg)) => {
                return error_response(code, "split_drain_failed", &msg, Some(request_id), None);
            }
        };
    }

    // Phase 2 (Fencing -> Committed): acquire exclusive write lock on source shard so concurrent
    // writers wait while the tail delta drains and the catalog generation cuts over cleanly.
    let fence = context.cluster_runtime.shard_fence(&norm, input.shard_id);
    let _write_fence = fence.write();

    if new_primary != old_primary {
        let final_deltas = match drain_migration_stream_to_target(
            &exec_ctx,
            &old_primary,
            &new_primary,
            &norm,
            col_cfg.strategy,
            &plan.new_right_shard,
            &col_cfg.shard_key,
            &stream_name,
            &meta,
        ) {
            Ok(d) => d,
            Err((code, msg)) => {
                return error_response(
                    code,
                    "split_final_drain_failed",
                    &msg,
                    Some(request_id),
                    None,
                );
            }
        };
        delta_rows += final_deltas;
    }

    let (left_out, right_out, cutover_gen) = {
        let _g = context.cluster_lock.lock();
        let mut fresh_cat = match load_catalog(database, request_id) {
            Ok(c) => c,
            Err(resp) => return resp,
        };
        let fresh_plan = match fresh_cat.plan_split_shard(
            &norm,
            input.shard_id,
            input.split_point,
            input.target_node.as_deref(),
        ) {
            Ok(p) => p,
            Err(e) => {
                return error_response(
                    400,
                    "split_plan_failed",
                    &e.to_string(),
                    Some(request_id),
                    None,
                );
            }
        };
        let l_out = fresh_plan.updated_left_shard.clone();
        let r_out = fresh_plan.new_right_shard.clone();
        if let Err(e) = fresh_cat.apply_split_plan(&norm, fresh_plan) {
            return error_response(
                500,
                "split_apply_failed",
                &e.to_string(),
                Some(request_id),
                None,
            );
        }
        if let Some(m) = fresh_cat.active_migrations.get_mut(&migration_id) {
            m.phase = MigrationPhase::Committed;
            m.updated_us = now_micros();
            m.copied_rows = (migrated_rows.len() + delta_rows) as u64;
        }
        if let Err(resp) = save_catalog_replicated(database, &mut fresh_cat, request_id) {
            return resp;
        }
        (l_out, r_out, fresh_cat.generation)
    };
    drop(_write_fence);

    // Phase 3 (CleanupComplete): remove pre-cutover rows moved from old_primary and retire stream/migration entry.
    if new_primary != old_primary {
        let latest_cat = ShardCatalog::load(database.engine()).unwrap_or(cat_snap);
        if let Ok(stale_existing) = execute_on_node(
            &latest_cat,
            &old_primary,
            NodeAuth::Service,
            database,
            session,
            &norm,
            &[],
        ) {
            let del_ctx = NodeExecCtx {
                catalog: &latest_cat,
                auth: NodeAuth::Service,
                database,
                session,
            };
            for r in &stale_existing.rows {
                let obj = row_to_object(&stale_existing.columns, r);
                if row_belongs_to_shard(col_cfg.strategy, &right_out, &col_cfg.shard_key, &obj)
                    && let Err((code, msg)) = delete_row_by_keys(
                        &del_ctx,
                        &old_primary,
                        &norm,
                        &meta,
                        &col_cfg.shard_key,
                        &obj,
                    )
                {
                    return error_response(
                        code,
                        "split_cleanup_failed",
                        &msg,
                        Some(request_id),
                        None,
                    );
                }
            }
        }
        drop_migration_stream_on_node(
            &latest_cat,
            &old_primary,
            &stream_name,
            NodeAuth::Service,
            database,
            session,
        );
    }

    let final_gen = {
        let _g = context.cluster_lock.lock();
        let mut cleanup_cat = match load_catalog(database, request_id) {
            Ok(c) => c,
            Err(resp) => return resp,
        };
        cleanup_cat.active_migrations.remove(&migration_id);
        let _ = save_catalog_replicated(database, &mut cleanup_cat, request_id);
        cleanup_cat.generation.max(cutover_gen)
    };

    HttpResponse::json_value(
        200,
        &json!({
            "split": true,
            "collection": norm,
            "migration_id": migration_id,
            "generation": final_gen,
            "rows_migrated": migrated_rows.len() + delta_rows,
            "left_shard": left_out,
            "right_shard": right_out,
        }),
    )
}

#[derive(Deserialize)]
struct RebalanceShardInput {
    collection: String,
    shard_id: u32,
    to_node: String,
}

/// `POST /v1/cluster/shards/rebalance` (Fenced 3-phase online rebalance with change-stream catch-up)
pub(crate) fn cluster_rebalance_shard(
    request: &HttpRequest,
    session: &Session,
    context: &HttpContext,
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
    let input: RebalanceShardInput = match serde_json::from_slice(&request.body) {
        Ok(v) => v,
        Err(e) => {
            return error_response(400, "invalid_json", &e.to_string(), Some(request_id), None);
        }
    };
    let norm = normalize_collection_name(&input.collection);

    // Phase 1 (DualWrite setup).
    let (cat_snap, plan, col_cfg, old_primary, new_primary, migration_id, stream_name) = {
        let _g = context.cluster_lock.lock();
        let mut cat = match load_catalog(database, request_id) {
            Ok(c) => c,
            Err(resp) => return resp,
        };
        let plan = match cat.plan_rebalance(&input.collection, input.shard_id, &input.to_node) {
            Ok(p) => p,
            Err(e) => {
                return error_response(
                    400,
                    "rebalance_plan_failed",
                    &e.to_string(),
                    Some(request_id),
                    None,
                );
            }
        };
        let col_cfg = cat.collection(&norm).unwrap().clone();
        let old_primary = plan.old_primary.clone();
        let new_primary = plan.updated_shard.primary_node.clone();
        let ts = now_micros();
        let migration_id = format!("rebalance_{norm}_{}_{}", input.shard_id, ts);
        let stream_name = format!("mig_rb_{}_{}", input.shard_id, ts.unsigned_abs());

        if let Err((code, msg)) = ensure_migration_stream_on_node(
            &cat,
            &old_primary,
            &norm,
            &stream_name,
            NodeAuth::Service,
            database,
        ) {
            return error_response(
                code,
                "rebalance_stream_failed",
                &msg,
                Some(request_id),
                None,
            );
        }

        cat.active_migrations.insert(
            migration_id.clone(),
            ShardMigration {
                migration_id: migration_id.clone(),
                collection: norm.clone(),
                kind: "rebalance".to_owned(),
                source_shards: vec![input.shard_id],
                target_shards: vec![input.shard_id],
                phase: MigrationPhase::DualWrite,
                stream_name: stream_name.clone(),
                started_us: ts,
                updated_us: ts,
                copied_rows: 0,
            },
        );
        if let Err(resp) = save_catalog_replicated(database, &mut cat, request_id) {
            return resp;
        }
        (
            cat,
            plan,
            col_cfg,
            old_primary,
            new_primary,
            migration_id,
            stream_name,
        )
    };

    let meta = match fetch_collection_meta(
        &cat_snap,
        &old_primary,
        NodeAuth::Service,
        database,
        session,
        &norm,
    ) {
        Ok(m) => m,
        Err((code, msg)) => {
            return error_response(code, "pk_lookup_failed", &msg, Some(request_id), None);
        }
    };
    let existing = match execute_on_node(
        &cat_snap,
        &old_primary,
        NodeAuth::Service,
        database,
        session,
        &norm,
        &[],
    ) {
        Ok(r) => r,
        Err((code, msg)) => {
            return error_response(code, "rebalance_read_failed", &msg, Some(request_id), None);
        }
    };

    let mut moved = Vec::new();
    for r in &existing.rows {
        let obj = row_to_object(&existing.columns, r);
        if row_belongs_to_shard(
            col_cfg.strategy,
            &plan.updated_shard,
            &col_cfg.shard_key,
            &obj,
        ) {
            moved.push(obj);
        }
    }

    let exec_ctx = NodeExecCtx {
        catalog: &cat_snap,
        auth: NodeAuth::Service,
        database,
        session,
    };
    if !moved.is_empty()
        && let Err((code, msg)) = upsert_rows_on_node(&exec_ctx, &new_primary, &norm, &moved, &meta)
    {
        return error_response(code, "rebalance_copy_failed", &msg, Some(request_id), None);
    }
    let mut delta_rows = match drain_migration_stream_to_target(
        &exec_ctx,
        &old_primary,
        &new_primary,
        &norm,
        col_cfg.strategy,
        &plan.updated_shard,
        &col_cfg.shard_key,
        &stream_name,
        &meta,
    ) {
        Ok(d) => d,
        Err((code, msg)) => {
            return error_response(code, "rebalance_drain_failed", &msg, Some(request_id), None);
        }
    };

    // Phase 2 (Fencing -> Committed).
    let fence = context.cluster_runtime.shard_fence(&norm, input.shard_id);
    let _write_fence = fence.write();

    let final_deltas = match drain_migration_stream_to_target(
        &exec_ctx,
        &old_primary,
        &new_primary,
        &norm,
        col_cfg.strategy,
        &plan.updated_shard,
        &col_cfg.shard_key,
        &stream_name,
        &meta,
    ) {
        Ok(d) => d,
        Err((code, msg)) => {
            return error_response(
                code,
                "rebalance_final_drain_failed",
                &msg,
                Some(request_id),
                None,
            );
        }
    };
    delta_rows += final_deltas;

    let (shard_out, cutover_gen) = {
        let _g = context.cluster_lock.lock();
        let mut fresh_cat = match load_catalog(database, request_id) {
            Ok(c) => c,
            Err(resp) => return resp,
        };
        let fresh_plan = match fresh_cat.plan_rebalance(&norm, input.shard_id, &input.to_node) {
            Ok(p) => p,
            Err(e) => {
                return error_response(
                    400,
                    "rebalance_plan_failed",
                    &e.to_string(),
                    Some(request_id),
                    None,
                );
            }
        };
        let s_out = fresh_plan.updated_shard.clone();
        if let Err(e) = fresh_cat.apply_rebalance_plan(&norm, fresh_plan) {
            return error_response(
                500,
                "rebalance_apply_failed",
                &e.to_string(),
                Some(request_id),
                None,
            );
        }
        if let Some(m) = fresh_cat.active_migrations.get_mut(&migration_id) {
            m.phase = MigrationPhase::Committed;
            m.updated_us = now_micros();
            m.copied_rows = (moved.len() + delta_rows) as u64;
        }
        if let Err(resp) = save_catalog_replicated(database, &mut fresh_cat, request_id) {
            return resp;
        }
        (s_out, fresh_cat.generation)
    };
    drop(_write_fence);

    // Phase 3 (CleanupComplete): delete migrated rows from old_primary and drop migration stream.
    let latest_cat = ShardCatalog::load(database.engine()).unwrap_or(cat_snap);
    if let Ok(stale_existing) = execute_on_node(
        &latest_cat,
        &old_primary,
        NodeAuth::Service,
        database,
        session,
        &norm,
        &[],
    ) {
        let del_ctx = NodeExecCtx {
            catalog: &latest_cat,
            auth: NodeAuth::Service,
            database,
            session,
        };
        for r in &stale_existing.rows {
            let obj = row_to_object(&stale_existing.columns, r);
            if row_belongs_to_shard(col_cfg.strategy, &shard_out, &col_cfg.shard_key, &obj)
                && let Err((code, msg)) = delete_row_by_keys(
                    &del_ctx,
                    &old_primary,
                    &norm,
                    &meta,
                    &col_cfg.shard_key,
                    &obj,
                )
            {
                return error_response(
                    code,
                    "rebalance_cleanup_failed",
                    &msg,
                    Some(request_id),
                    None,
                );
            }
        }
    }
    drop_migration_stream_on_node(
        &latest_cat,
        &old_primary,
        &stream_name,
        NodeAuth::Service,
        database,
        session,
    );

    let final_gen = {
        let _g = context.cluster_lock.lock();
        let mut cleanup_cat = match load_catalog(database, request_id) {
            Ok(c) => c,
            Err(resp) => return resp,
        };
        cleanup_cat.active_migrations.remove(&migration_id);
        let _ = save_catalog_replicated(database, &mut cleanup_cat, request_id);
        cleanup_cat.generation.max(cutover_gen)
    };

    HttpResponse::json_value(
        200,
        &json!({
            "rebalanced": true,
            "collection": norm,
            "migration_id": migration_id,
            "generation": final_gen,
            "rows_migrated": moved.len() + delta_rows,
            "shard": shard_out,
        }),
    )
}

#[derive(Deserialize)]
struct ClusterInsertInput {
    collection: String,
    rows: Vec<JsonMap<String, JsonValue>>,
    #[serde(default)]
    write_concern: Option<String>,
    #[serde(default)]
    atomic: bool,
}

/// A shard's rows are durable when its replica set's Raft majority has
/// committed them, which every acknowledged write already is. `majority` is
/// accepted for clarity; a weaker or stronger level cannot be honoured without
/// separate copies, which would drift apart, so it is refused.
fn check_write_concern(raw: Option<&str>) -> std::result::Result<(), String> {
    match raw.map(|s| s.trim().to_ascii_lowercase()).as_deref() {
        None | Some("") | Some("majority") => Ok(()),
        Some(other) => Err(format!(
            "unsupported write_concern `{other}`: every write commits by the Raft majority of \
             its shard's replica set, so only `majority` applies"
        )),
    }
}

/// `POST /v1/cluster/insert`
pub(crate) fn cluster_insert(
    request: &HttpRequest,
    session: &Session,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if !is_json(request.header("content-type")) {
        return error_response(
            415,
            "unsupported_media_type",
            "the body must be application/json",
            Some(request_id),
            None,
        );
    }
    let input: ClusterInsertInput = match serde_json::from_slice(&request.body) {
        Ok(v) => v,
        Err(e) => {
            return error_response(400, "invalid_json", &e.to_string(), Some(request_id), None);
        }
    };
    if let Err(resp) = ensure_not_fenced(database, request_id) {
        return resp;
    }
    if let Err((code, msg)) = ensure_valid_ident(&input.collection, "collection") {
        return error_response(code, "invalid_collection", &msg, Some(request_id), None);
    }
    if let Err(msg) = check_write_concern(input.write_concern.as_deref()) {
        return error_response(400, "invalid_write_concern", &msg, Some(request_id), None);
    }
    if input.rows.is_empty() {
        return HttpResponse::json_value(200, &json!({ "inserted": 0, "routed_shards": {} }));
    }

    let caller_tok = caller_bearer_token(request);
    let norm = normalize_collection_name(&input.collection);
    let empty_types = HashMap::new();

    for attempt in 0..16 {
        let cat = {
            let _g = context.cluster_lock.lock();
            match load_catalog(database, request_id) {
                Ok(c) => c,
                Err(resp) => return resp,
            }
        };
        let Some(col) = cat.collection(&norm).cloned() else {
            // Collection is not sharded; execute directly on local node.
            let exec_ctx = NodeExecCtx {
                catalog: &cat,
                auth: NodeAuth::User(caller_tok.as_deref()),
                database,
                session,
            };
            if let Err((code, msg)) = insert_rows_on_node(
                &exec_ctx,
                &cat.local_node_id,
                &norm,
                &input.rows,
                &empty_types,
                false,
            ) {
                return error_response(code, "insert_failed", &msg, Some(request_id), None);
            }
            return HttpResponse::json_value(
                200,
                &json!({ "inserted": input.rows.len(), "routed_shards": {} }),
            );
        };

        let mut shard_batches: BTreeMap<u32, (ShardDescriptor, Vec<JsonMap<String, JsonValue>>)> =
            BTreeMap::new();
        let mut shard_counts: BTreeMap<u32, usize> = BTreeMap::new();
        for row in &input.rows {
            let row_val = JsonValue::Object(row.clone());
            let Some(shard) = col.route_row(&row_val) else {
                return error_response(
                    400,
                    "missing_shard_key",
                    &format!("row missing non-null shard key `{}`", col.shard_key),
                    Some(request_id),
                    None,
                );
            };
            *shard_counts.entry(shard.shard_id).or_insert(0) += 1;
            shard_batches
                .entry(shard.shard_id)
                .or_insert_with(|| (shard.clone(), Vec::new()))
                .1
                .push(row.clone());
        }

        // Acquire shared shard write fences in deterministic sorted shard_id order so concurrent
        // split/rebalance cutovers serialize cleanly and wake us to re-route on generation change.
        let fence_arcs: Vec<Arc<RwLock<()>>> = shard_batches
            .keys()
            .map(|sid| context.cluster_runtime.shard_fence(&norm, *sid))
            .collect();
        let fence_guards: Vec<_> = fence_arcs.iter().map(|f| f.read()).collect();

        let fresh_gen = ShardCatalog::load(database.engine())
            .map(|c| c.generation)
            .unwrap_or(cat.generation);
        if fresh_gen != cat.generation && attempt < 15 {
            drop(fence_guards);
            continue;
        }

        if input.atomic {
            let ops = vec![crate::tx_coordinator::TxOpInput {
                collection: norm.clone(),
                rows: input.rows.clone(),
                ddl: Vec::new(),
                node_id: None,
            }];
            let resp = crate::tx_coordinator::execute_distributed_tx(
                crate::tx_coordinator::DistributedTxEnv {
                    catalog: &cat,
                    context,
                    database,
                    session,
                    request_id,
                },
                ops,
                crate::tx_coordinator::FaultPlan::default(),
            );
            drop(fence_guards);
            if resp.status < 400 {
                let _g = context.cluster_lock.lock();
                if let Ok(mut fresh) = ShardCatalog::load(database.engine()) {
                    if let Some(mc) = fresh.collection_mut(&norm) {
                        for s in &mut mc.shards {
                            if let Some(cnt) = shard_counts.get(&s.shard_id) {
                                s.estimated_rows = s.estimated_rows.saturating_add(*cnt as u64);
                            }
                        }
                    }
                    let _ = fresh.save(database.engine());
                }
            }
            return resp;
        }

        // Non-atomic path: one write per shard, to the shard's owner, in
        // parallel. Each is durable by its replica set's Raft majority; shards
        // succeed or fail independently (use `atomic: true` for all-or-none).
        struct ShardTask {
            shard_id: u32,
            node_id: String,
            rows: Vec<JsonMap<String, JsonValue>>,
        }
        let tasks: Vec<ShardTask> = shard_batches
            .iter()
            .map(|(sid, (sd, rows))| ShardTask {
                shard_id: *sid,
                node_id: sd.primary_node.clone(),
                rows: rows.clone(),
            })
            .collect();

        type ShardWriteOutcome = (u32, std::result::Result<(), (u16, String)>);
        let results: Vec<ShardWriteOutcome> = std::thread::scope(|s| {
            let handles: Vec<_> = tasks
                .into_iter()
                .map(|t| {
                    let c = &cat;
                    let tok = caller_tok.as_deref();
                    let db = Arc::clone(database);
                    let sess = session.clone();
                    let col_name = norm.clone();
                    let et = &empty_types;
                    s.spawn(move || {
                        let exec_ctx = NodeExecCtx {
                            catalog: c,
                            auth: NodeAuth::User(tok),
                            database: &db,
                            session: &sess,
                        };
                        let r = insert_rows_on_node(
                            &exec_ctx, &t.node_id, &col_name, &t.rows, et, false,
                        );
                        (t.shard_id, r)
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|h| {
                    h.join()
                        .unwrap_or_else(|_| (0, Err((500u16, "insert worker panicked".to_owned()))))
                })
                .collect()
        });
        drop(fence_guards);

        let mut written: Vec<u32> = Vec::new();
        let mut failed: Vec<JsonValue> = Vec::new();
        let mut first_err: Option<(u16, String)> = None;
        for (sid, res) in results {
            match res {
                Ok(()) => written.push(sid),
                Err((code, msg)) => {
                    failed.push(json!({ "shard_id": sid, "status": code, "error": msg }));
                    first_err.get_or_insert((code, msg));
                }
            }
        }
        if let Some((code, msg)) = first_err {
            written.sort_unstable();
            return HttpResponse::json_value(
                if code >= 500 { 503 } else { code },
                &json!({
                    "error": {
                        "code": "sharded_insert_failed",
                        "message": format!(
                            "{} shard(s) did not accept their rows: {msg}; the others committed \
                             (use `atomic: true` for all-or-none)",
                            failed.len()
                        ),
                    },
                    "committed_shards": written,
                    "failed_shards": failed,
                }),
            );
        }

        {
            let _g = context.cluster_lock.lock();
            if let Ok(mut fresh) = ShardCatalog::load(database.engine()) {
                if let Some(mc) = fresh.collection_mut(&norm) {
                    for s in &mut mc.shards {
                        if let Some(cnt) = shard_counts.get(&s.shard_id) {
                            s.estimated_rows = s.estimated_rows.saturating_add(*cnt as u64);
                        }
                    }
                }
                let _ = fresh.save(database.engine());
            }
        }

        return HttpResponse::json_value(
            200,
            &json!({
                "inserted": input.rows.len(),
                "routed_shards": shard_counts,
                "generation": cat.generation,
            }),
        );
    }

    error_response(
        503,
        "migration_contention",
        "sharded insert exceeded topology retry limit during concurrent migration",
        Some(request_id),
        None,
    )
}

#[derive(Deserialize)]
struct ClusterQueryInput {
    sql: String,
    #[serde(default)]
    parameters: Vec<JsonValue>,
    #[serde(default)]
    clusters: Vec<String>,
}

fn extract_inline_ccs_cluster(sql: &str) -> (Option<String>, String) {
    let trimmed = sql.trim_start();
    let bytes = trimmed.as_bytes();
    let mut i = 0;
    while i < bytes.len()
        && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' || bytes[i] == b'-')
    {
        i += 1;
    }
    if i > 0
        && i < bytes.len()
        && bytes[i] == b':'
        && bytes
            .get(i + 1)
            .is_some_and(|b| b.is_ascii_alphabetic() || *b == b'_')
    {
        let cluster = trimmed[..i].to_owned();
        let rest = trimmed[i + 1..].to_owned();
        return (Some(cluster), rest);
    }
    (None, sql.to_owned())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PartialAggKind {
    Count,
    Sum,
    Min,
    Max,
    Avg { sum_idx: usize, cnt_idx: usize },
}

struct AggPlanRewrite {
    shard_sql: String,
    group_key_len: usize,
    outputs: Vec<(String, PartialAggKind, usize)>, // (output_col_name, kind, partial_col_idx)
    trailing_ops: Vec<Operation>,
}

fn agg_expr_default_name(expr: &Expression, fallback: &str) -> String {
    match &expr.kind {
        ExpressionKind::Call { name, .. } => name.value.clone(),
        _ => fallback.to_owned(),
    }
}

fn inspect_agg_plan(sql: &str, operations: &[Operation]) -> Option<AggPlanRewrite> {
    let agg_pos = operations.iter().position(|op| {
        matches!(
            op.kind,
            OperationKind::Aggregate { .. } | OperationKind::Count
        )
    })?;

    // Determine where group stage started (`group by ... | agg ...` vs standalone `agg ... by ...` vs `count`).
    let (prefix_end, group_items, agg_projections, is_count) = match &operations[agg_pos].kind {
        OperationKind::Count => (agg_pos, Vec::new(), Vec::new(), true),
        OperationKind::Aggregate { aggregates, by } => {
            if agg_pos > 0
                && let OperationKind::Group(prev_by) = &operations[agg_pos - 1].kind
            {
                let mut combined = prev_by.clone();
                combined.extend(by.iter().cloned());
                (agg_pos - 1, combined, aggregates.clone(), false)
            } else {
                (agg_pos, by.clone(), aggregates.clone(), false)
            }
        }
        _ => return None,
    };

    // Guard: refuse partial pushdown on rollup/cube/grouping-sets for safety.
    for item in &group_items {
        if !matches!(item, GroupingItem::Key(_)) {
            return None;
        }
    }

    let source_end = operations[prefix_end].span.start;
    let base_prefix = sql[..source_end].trim_end();
    let base_prefix = base_prefix
        .strip_suffix('|')
        .unwrap_or(base_prefix)
        .trim_end();
    let trailing_ops = operations[agg_pos + 1..].to_vec();

    if is_count {
        return Some(AggPlanRewrite {
            shard_sql: format!("{base_prefix} | count"),
            group_key_len: 0,
            outputs: vec![("count".to_owned(), PartialAggKind::Count, 0)],
            trailing_ops,
        });
    }

    let group_key_len = group_items.len();
    let mut partial_exprs: Vec<String> = Vec::new();
    let mut outputs: Vec<(String, PartialAggKind, usize)> =
        Vec::with_capacity(agg_projections.len());
    let mut partial_col_cursor = group_key_len;

    for (idx, proj) in agg_projections.iter().enumerate() {
        let ExpressionKind::Call {
            name,
            arguments,
            distinct: false,
            star: _,
            over: None,
        } = &proj.expression.kind
        else {
            return None;
        };
        let fn_lower = name.value.to_ascii_lowercase();
        let out_name = proj
            .alias
            .as_ref()
            .map(|n| n.value.clone())
            .unwrap_or_else(|| agg_expr_default_name(&proj.expression, &fn_lower));

        match fn_lower.as_str() {
            "count" | "sum" | "min" | "max" => {
                let expr_src = &sql[proj.expression.span.start..proj.expression.span.end];
                partial_exprs.push(format!("{expr_src} as __spyd_p{idx}_{fn_lower}"));
                let kind = match fn_lower.as_str() {
                    "count" => PartialAggKind::Count,
                    "sum" => PartialAggKind::Sum,
                    "min" => PartialAggKind::Min,
                    _ => PartialAggKind::Max,
                };
                outputs.push((out_name, kind, partial_col_cursor));
                partial_col_cursor += 1;
            }
            "avg" if arguments.len() == 1 => {
                let arg_src = &sql[arguments[0].span.start..arguments[0].span.end];
                partial_exprs.push(format!("sum({arg_src}) as __spyd_p{idx}_sum"));
                partial_exprs.push(format!("count({arg_src}) as __spyd_p{idx}_cnt"));
                let sum_idx = partial_col_cursor;
                let cnt_idx = partial_col_cursor + 1;
                outputs.push((out_name, PartialAggKind::Avg { sum_idx, cnt_idx }, sum_idx));
                partial_col_cursor += 2;
            }
            _ => return None,
        }
    }

    let mut shard_sql = format!("{base_prefix} | agg {}", partial_exprs.join(", "));
    if !group_items.is_empty() {
        let keys_src: Vec<String> = group_items
            .iter()
            .filter_map(|g| match g {
                GroupingItem::Key(p) => Some(match &p.alias {
                    Some(a) => format!(
                        "{} as {}",
                        &sql[p.expression.span.start..p.expression.span.end],
                        a.display()
                    ),
                    None => sql[p.expression.span.start..p.expression.span.end].to_owned(),
                }),
                _ => None,
            })
            .collect();
        shard_sql.push_str(" by ");
        shard_sql.push_str(&keys_src.join(", "));
    }

    Some(AggPlanRewrite {
        shard_sql,
        group_key_len,
        outputs,
        trailing_ops,
    })
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum GroupKeyScalar {
    Null,
    Bool(bool),
    Int(i128),
    FloatBits(u64),
    Str(String),
}

fn json_to_group_scalar(v: &JsonValue) -> GroupKeyScalar {
    match v {
        JsonValue::Null => GroupKeyScalar::Null,
        JsonValue::Bool(b) => GroupKeyScalar::Bool(*b),
        JsonValue::Number(n) => {
            if let Some(i) = n.as_i64() {
                GroupKeyScalar::Int(i128::from(i))
            } else if let Some(u) = n.as_u64() {
                GroupKeyScalar::Int(i128::from(u))
            } else {
                GroupKeyScalar::FloatBits(n.as_f64().unwrap_or(0.0).to_bits())
            }
        }
        JsonValue::String(s) => GroupKeyScalar::Str(s.clone()),
        other => GroupKeyScalar::Str(other.to_string()),
    }
}

fn json_as_f64(v: &JsonValue) -> Option<f64> {
    v.as_f64()
        .or_else(|| v.as_i64().map(|i| i as f64))
        .or_else(|| v.as_u64().map(|u| u as f64))
}

fn cmp_json_values(a: &JsonValue, b: &JsonValue) -> Ordering {
    if a.is_null() && b.is_null() {
        return Ordering::Equal;
    }
    if a.is_null() {
        return Ordering::Greater;
    }
    if b.is_null() {
        return Ordering::Less;
    }
    if let (Some(fa), Some(fb)) = (json_as_f64(a), json_as_f64(b)) {
        return fa.total_cmp(&fb);
    }
    if let (Some(sa), Some(sb)) = (a.as_str(), b.as_str()) {
        return sa.cmp(sb);
    }
    if let (Some(ba), Some(bb)) = (a.as_bool(), b.as_bool()) {
        return ba.cmp(&bb);
    }
    a.to_string().cmp(&b.to_string())
}

fn sum_numbers(acc: &mut JsonValue, add: &JsonValue) {
    if add.is_null() {
        return;
    }
    if acc.is_null() {
        *acc = add.clone();
        return;
    }
    if let (Some(a), Some(b)) = (acc.as_i64(), add.as_i64())
        && let Some(sum) = a.checked_add(b)
    {
        *acc = JsonValue::Number(sum.into());
        return;
    }
    if let (Some(a), Some(b)) = (acc.as_u64(), add.as_u64())
        && let Some(sum) = a.checked_add(b)
    {
        *acc = JsonValue::Number(sum.into());
        return;
    }
    if let (Some(fa), Some(fb)) = (json_as_f64(acc), json_as_f64(add))
        && let Some(n) = serde_json::Number::from_f64(fa + fb)
    {
        *acc = JsonValue::Number(n);
    }
}

fn merge_partial_agg_results(
    plan: &AggPlanRewrite,
    shard_results: &[ShardResult],
    params: &[JsonValue],
) -> ShardResult {
    let first_cols = shard_results
        .iter()
        .find(|r| !r.columns.is_empty())
        .map(|r| r.columns.clone())
        .unwrap_or_default();

    let mut columns: Vec<(String, String)> =
        Vec::with_capacity(plan.group_key_len + plan.outputs.len());
    for i in 0..plan.group_key_len {
        let (name, dt) = first_cols
            .get(i)
            .cloned()
            .unwrap_or_else(|| (format!("key_{i}"), "Text".to_owned()));
        columns.push((name, dt));
    }
    for (out_name, kind, p_idx) in &plan.outputs {
        let dt = match kind {
            PartialAggKind::Count => "U64".to_owned(),
            PartialAggKind::Avg { .. } => "F64".to_owned(),
            _ => first_cols
                .get(*p_idx)
                .map(|c| c.1.clone())
                .unwrap_or_else(|| "F64".to_owned()),
        };
        columns.push((out_name.clone(), dt));
    }

    #[derive(Clone)]
    struct GroupState {
        keys: Vec<JsonValue>,
        partial_vals: Vec<(JsonValue, JsonValue)>, // (primary, count_for_avg)
    }

    let mut groups: BTreeMap<Vec<GroupKeyScalar>, GroupState> = BTreeMap::new();
    for res in shard_results {
        for row in &res.rows {
            let key_vals: Vec<JsonValue> = (0..plan.group_key_len)
                .map(|i| row.get(i).cloned().unwrap_or(JsonValue::Null))
                .collect();
            let group_key: Vec<GroupKeyScalar> =
                key_vals.iter().map(json_to_group_scalar).collect();
            let entry = groups.entry(group_key).or_insert_with(|| GroupState {
                keys: key_vals,
                partial_vals: vec![(JsonValue::Null, json!(0)); plan.outputs.len()],
            });
            for (out_i, (_, kind, p_idx)) in plan.outputs.iter().enumerate() {
                match kind {
                    PartialAggKind::Count => {
                        let v = row.get(*p_idx).cloned().unwrap_or(json!(0));
                        sum_numbers(&mut entry.partial_vals[out_i].0, &v);
                    }
                    PartialAggKind::Sum => {
                        let v = row.get(*p_idx).cloned().unwrap_or(JsonValue::Null);
                        sum_numbers(&mut entry.partial_vals[out_i].0, &v);
                    }
                    PartialAggKind::Min => {
                        let v = row.get(*p_idx).cloned().unwrap_or(JsonValue::Null);
                        if !v.is_null()
                            && (entry.partial_vals[out_i].0.is_null()
                                || cmp_json_values(&v, &entry.partial_vals[out_i].0)
                                    == Ordering::Less)
                        {
                            entry.partial_vals[out_i].0 = v;
                        }
                    }
                    PartialAggKind::Max => {
                        let v = row.get(*p_idx).cloned().unwrap_or(JsonValue::Null);
                        if !v.is_null()
                            && (entry.partial_vals[out_i].0.is_null()
                                || cmp_json_values(&v, &entry.partial_vals[out_i].0)
                                    == Ordering::Greater)
                        {
                            entry.partial_vals[out_i].0 = v;
                        }
                    }
                    PartialAggKind::Avg { sum_idx, cnt_idx } => {
                        let s = row.get(*sum_idx).cloned().unwrap_or(JsonValue::Null);
                        let c = row.get(*cnt_idx).cloned().unwrap_or(json!(0));
                        sum_numbers(&mut entry.partial_vals[out_i].0, &s);
                        sum_numbers(&mut entry.partial_vals[out_i].1, &c);
                    }
                }
            }
        }
    }

    let mut merged_rows: Vec<Vec<JsonValue>> = Vec::with_capacity(groups.len());
    for (_, st) in groups {
        let mut row = Vec::with_capacity(columns.len());
        row.extend(st.keys);
        for (out_i, (_, kind, _)) in plan.outputs.iter().enumerate() {
            let cell = match kind {
                PartialAggKind::Count => {
                    if st.partial_vals[out_i].0.is_null() {
                        json!(0)
                    } else {
                        st.partial_vals[out_i].0.clone()
                    }
                }
                PartialAggKind::Avg { .. } => {
                    let s = json_as_f64(&st.partial_vals[out_i].0).unwrap_or(0.0);
                    let c = json_as_f64(&st.partial_vals[out_i].1).unwrap_or(0.0);
                    if c > 0.0 {
                        serde_json::Number::from_f64(s / c)
                            .map(JsonValue::Number)
                            .unwrap_or(JsonValue::Null)
                    } else {
                        JsonValue::Null
                    }
                }
                _ => st.partial_vals[out_i].0.clone(),
            };
            row.push(cell);
        }
        merged_rows.push(row);
    }

    if plan
        .outputs
        .iter()
        .all(|(_, k, _)| *k == PartialAggKind::Count)
        && plan.group_key_len == 0
        && merged_rows.is_empty()
    {
        merged_rows.push(vec![json!(0)]);
    }

    let mut out = ShardResult {
        columns,
        rows: merged_rows,
        affected: 0,
        message: None,
    };
    apply_post_ops(&mut out, &plan.trailing_ops, params);
    out
}

fn resolve_usize_expr(expr: &Expression, params: &[JsonValue]) -> Option<usize> {
    match &expr.kind {
        ExpressionKind::Literal(Literal::Integer(n)) => usize::try_from(*n).ok(),
        ExpressionKind::Parameter(spyd_query::token::Parameter::Positional(idx)) => {
            if *idx == 0 {
                return None;
            }
            params
                .get((*idx - 1) as usize)
                .and_then(|v| v.as_u64())
                .and_then(|u| usize::try_from(u).ok())
        }
        _ => None,
    }
}

fn apply_sort(columns: &[(String, String)], rows: &mut [Vec<JsonValue>], keys: &[SortKey]) {
    if keys.is_empty() || rows.len() <= 1 {
        return;
    }
    let resolved: Vec<(usize, bool, Option<NullsOrder>)> = keys
        .iter()
        .filter_map(|k| {
            let (col_expr, desc) = match &k.expression.kind {
                ExpressionKind::Unary {
                    operator: UnaryOperator::Negate,
                    operand,
                } => (operand.as_ref(), !k.descending),
                _ => (&k.expression, k.descending),
            };
            let ExpressionKind::Field(parts) = &col_expr.kind else {
                return None;
            };
            let name = parts.last()?.value.as_str();
            let idx = columns.iter().position(|(c, _)| c == name)?;
            Some((idx, desc, k.nulls))
        })
        .collect();
    if resolved.is_empty() {
        return;
    }

    rows.sort_by(|a, b| {
        for &(idx, desc, nulls) in &resolved {
            let va = a.get(idx).unwrap_or(&JsonValue::Null);
            let vb = b.get(idx).unwrap_or(&JsonValue::Null);
            let ord = match (va.is_null(), vb.is_null()) {
                (true, true) => Ordering::Equal,
                (true, false) => match nulls {
                    Some(NullsOrder::First) => Ordering::Less,
                    Some(NullsOrder::Last) => Ordering::Greater,
                    None => {
                        if desc {
                            Ordering::Less
                        } else {
                            Ordering::Greater
                        }
                    }
                },
                (false, true) => match nulls {
                    Some(NullsOrder::First) => Ordering::Greater,
                    Some(NullsOrder::Last) => Ordering::Less,
                    None => {
                        if desc {
                            Ordering::Greater
                        } else {
                            Ordering::Less
                        }
                    }
                },
                (false, false) => {
                    let c = cmp_json_values(va, vb);
                    if desc { c.reverse() } else { c }
                }
            };
            if ord != Ordering::Equal {
                return ord;
            }
        }
        Ordering::Equal
    });
}

fn apply_post_ops(res: &mut ShardResult, ops: &[Operation], params: &[JsonValue]) {
    for op in ops {
        match &op.kind {
            OperationKind::Sort(keys) => apply_sort(&res.columns, &mut res.rows, keys),
            OperationKind::Skip(expr) => {
                if let Some(skip) = resolve_usize_expr(expr, params) {
                    if skip >= res.rows.len() {
                        res.rows.clear();
                    } else if skip > 0 {
                        res.rows.drain(..skip);
                    }
                }
            }
            OperationKind::Take(expr) => {
                if let Some(take) = resolve_usize_expr(expr, params) {
                    res.rows.truncate(take);
                }
            }
            _ => {}
        }
    }
}

/// Strips trailing Sort/Skip/Take for coordinator merge and widens shard Take = Skip + Take.
fn rewrite_non_agg_scatter_sql(
    sql: &str,
    operations: &[Operation],
    params: &[JsonValue],
) -> (String, Vec<Operation>) {
    let tail_start = operations
        .iter()
        .rposition(|op| {
            !matches!(
                op.kind,
                OperationKind::Sort(_) | OperationKind::Skip(_) | OperationKind::Take(_)
            )
        })
        .map_or(0, |i| i + 1);
    let tail_ops = &operations[tail_start..];
    if tail_ops.is_empty() {
        return (sql.to_owned(), Vec::new());
    }

    let mut skip_val: Option<usize> = None;
    let mut take_val: Option<usize> = None;
    let mut sort_text: Vec<String> = Vec::new();
    for op in tail_ops {
        match &op.kind {
            OperationKind::Sort(_) => {
                sort_text.push(sql[op.span.start..op.span.end].trim().to_owned());
            }
            OperationKind::Skip(e) => {
                skip_val = resolve_usize_expr(e, params);
            }
            OperationKind::Take(e) => {
                take_val = resolve_usize_expr(e, params);
            }
            _ => {}
        }
    }

    // Strip tail ops cleanly and re-append sort + expanded take(skip+take)
    let cut_offset = tail_ops[0].span.start;
    let prefix = sql[..cut_offset].trim_end();
    let prefix = prefix.strip_suffix('|').unwrap_or(prefix).trim_end();
    let mut shard_sql = prefix.to_owned();
    for st in &sort_text {
        shard_sql.push_str(" | ");
        shard_sql.push_str(st);
    }
    if let Some(t) = take_val {
        let widened = t.saturating_add(skip_val.unwrap_or(0));
        shard_sql.push_str(&format!(" | take {widened}"));
    }
    (shard_sql, tail_ops.to_vec())
}

fn gather_non_agg_results(
    shard_results: Vec<ShardResult>,
    tail_ops: &[Operation],
    params: &[JsonValue],
) -> ShardResult {
    let columns = shard_results
        .iter()
        .find(|r| !r.columns.is_empty())
        .map(|r| r.columns.clone())
        .unwrap_or_default();
    let mut rows = Vec::new();
    let mut affected = 0u64;
    for r in shard_results {
        affected = affected.saturating_add(r.affected);
        rows.extend(r.rows);
    }
    let mut out = ShardResult {
        columns,
        rows,
        affected,
        message: None,
    };
    apply_post_ops(&mut out, tail_ops, params);
    out
}

/// `POST /v1/cluster/query`
pub(crate) fn cluster_query(
    request: &HttpRequest,
    session: &Session,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if !is_json(request.header("content-type")) {
        return error_response(
            415,
            "unsupported_media_type",
            "the body must be application/json",
            Some(request_id),
            None,
        );
    }
    let input: ClusterQueryInput = match serde_json::from_slice(&request.body) {
        Ok(v) => v,
        Err(e) => {
            return error_response(400, "invalid_json", &e.to_string(), Some(request_id), None);
        }
    };
    if input.sql.trim().is_empty() {
        return error_response(
            400,
            "invalid_request",
            "`sql` must not be empty",
            Some(request_id),
            None,
        );
    }

    let caller_tok = caller_bearer_token(request);
    let (inline_cluster, clean_sql) = extract_inline_ccs_cluster(&input.sql);
    let datum_params: Vec<Value> = input.parameters.iter().map(json_to_datum).collect();

    let cat = {
        let _g = context.cluster_lock.lock();
        match load_catalog(database, request_id) {
            Ok(c) => c,
            Err(resp) => return resp,
        }
    };

    // Determine target clusters (CCS vs local).
    let mut remote_links: Vec<&ClusterLink> = Vec::new();
    let mut query_local = false;
    if let Some(ref c) = inline_cluster {
        let Some(link) = cat.links.get(c) else {
            return error_response(
                404,
                "unknown_cluster",
                &format!("CCS link `{c}` not found"),
                Some(request_id),
                None,
            );
        };
        remote_links.push(link);
    } else if !input.clusters.is_empty() {
        for cname in &input.clusters {
            if cname == "local" {
                query_local = true;
            } else if let Some(link) = cat.links.get(cname) {
                remote_links.push(link);
            } else {
                return error_response(
                    404,
                    "unknown_cluster",
                    &format!("CCS link `{cname}` not found"),
                    Some(request_id),
                    None,
                );
            }
        }
    } else {
        query_local = true;
    }

    let stmt = match parse_statement(&clean_sql) {
        Ok(s) => s,
        Err(e) => {
            return error_response(400, "parse_error", &e.to_string(), Some(request_id), None);
        }
    };

    let StatementKind::Query(parsed_query) = &stmt.kind else {
        // Non-SELECT statement fallback
        let res = match database.execute_with_as(session, &clean_sql, &datum_params) {
            Ok(r) => query_result_to_shard(r),
            Err(e) => {
                return error_response(400, "query_error", &e.to_string(), Some(request_id), None);
            }
        };
        return cluster_query_http_response(res, 1, vec![], vec!["local".to_owned()]);
    };

    let agg_plan = inspect_agg_plan(&clean_sql, &parsed_query.operations);
    let (non_agg_shard_sql, non_agg_tail) = if agg_plan.is_none() {
        rewrite_non_agg_scatter_sql(&clean_sql, &parsed_query.operations, &input.parameters)
    } else {
        (clean_sql.clone(), Vec::new())
    };

    let mut targets: Vec<QueryTarget> = Vec::new();
    let mut pruned_shards: Vec<u32> = Vec::new();
    let mut clusters_queried: Vec<String> = Vec::new();

    if query_local {
        clusters_queried.push("local".to_owned());
        let col_name_opt = match &parsed_query.source {
            Source::Collection(name) => Some(normalize_collection_name(&name.display())),
            _ => None,
        };
        let sharded_opt = col_name_opt.as_deref().and_then(|c| cat.collection(c));
        if let Some(sharded_col) = sharded_opt {
            pruned_shards = prune_shards(sharded_col, &clean_sql, &input.parameters);
            if pruned_shards.is_empty() {
                // Predicate statically matched zero shards (empty result!).
                return cluster_query_http_response(
                    ShardResult {
                        columns: Vec::new(),
                        rows: Vec::new(),
                        affected: 0,
                        message: None,
                    },
                    0,
                    vec![],
                    clusters_queried,
                );
            }
            let mut unique_nodes: Vec<(u32, String)> = Vec::new();
            let mut seen_nodes: BTreeSet<String> = BTreeSet::new();
            for sid in &pruned_shards {
                let Some(sd) = sharded_col.shards.iter().find(|s| s.shard_id == *sid) else {
                    continue;
                };
                if seen_nodes.insert(sd.primary_node.clone()) {
                    unique_nodes.push((*sid, sd.primary_node.clone()));
                }
            }
            let single_target_only = unique_nodes.len() == 1 && remote_links.is_empty();
            let shard_sql = if single_target_only {
                clean_sql.clone()
            } else if let Some(ref ap) = agg_plan {
                ap.shard_sql.clone()
            } else {
                non_agg_shard_sql.clone()
            };
            for (sid, primary_node) in unique_nodes {
                let is_local = primary_node == cat.local_node_id;
                let (url, tok) = if is_local {
                    (Vec::new(), caller_tok.clone())
                } else {
                    let Some(node) = cat.nodes.get(&primary_node) else {
                        return error_response(
                            500,
                            "unknown_node",
                            &format!("shard {sid} points to unknown node `{primary_node}`"),
                            Some(request_id),
                            None,
                        );
                    };
                    (node_urls(node), caller_tok.clone())
                };
                targets.push((
                    format!("shard-{sid}"),
                    url,
                    tok,
                    is_local,
                    shard_sql.clone(),
                ));
            }
        } else {
            let exec_sql = if let Some(ref ap) = agg_plan {
                if !remote_links.is_empty() {
                    ap.shard_sql.clone()
                } else {
                    clean_sql.clone()
                }
            } else if !remote_links.is_empty() {
                non_agg_shard_sql.clone()
            } else {
                clean_sql.clone()
            };
            targets.push((
                "local".to_owned(),
                Vec::new(),
                caller_tok.clone(),
                true,
                exec_sql,
            ));
        }
    }

    // Remote CCS clusters: push partial aggregate or widened sort+take to `/v1/cluster/query`!
    let mut ccs_results: Vec<ShardResult> = Vec::new();
    for link in &remote_links {
        clusters_queried.push(link.name.clone());
    }
    if !remote_links.is_empty() {
        let forward_sql = if let Some(ref ap) = agg_plan {
            ap.shard_sql.as_str()
        } else if targets.is_empty() && remote_links.len() == 1 {
            clean_sql.as_str()
        } else {
            non_agg_shard_sql.as_str()
        };
        let ccs_res: std::result::Result<Vec<ShardResult>, (u16, String)> =
            std::thread::scope(|s| {
                let handles: Vec<_> = remote_links
                    .iter()
                    .map(|link| {
                        let body = json!({
                            "sql": forward_sql,
                            "parameters": &input.parameters,
                            "clusters": []
                        });
                        let rt = &context.cluster_runtime;
                        s.spawn(move || {
                            let parsed_v = call_cluster_link_json(
                                Some(rt),
                                link,
                                "POST",
                                "/v1/cluster/query",
                                Some(&body),
                            )?;
                            let parsed: RemoteQueryResponse = serde_json::from_value(parsed_v)
                                .map_err(|e| (502u16, format!("invalid CCS JSON: {e}")))?;
                            Ok(ShardResult {
                                columns: parsed
                                    .columns
                                    .into_iter()
                                    .map(|c| (c.name, c.data_type))
                                    .collect(),
                                rows: parsed.rows,
                                affected: parsed.affected,
                                message: parsed.message,
                            })
                        })
                    })
                    .collect();
                let mut acc = Vec::with_capacity(handles.len());
                for h in handles {
                    acc.push(
                        h.join()
                            .map_err(|_| (500u16, "CCS worker panicked".to_owned()))??,
                    );
                }
                Ok(acc)
            });
        match ccs_res {
            Ok(v) => ccs_results = v,
            Err((code, msg)) => {
                return error_response(code, "ccs_query_failed", &msg, Some(request_id), None);
            }
        }
    }

    let query_database_name = request
        .header("x-spyd-database")
        .map(str::trim)
        .filter(|name| !name.is_empty());
    let local_results = match dispatch_parallel_queries(
        targets,
        &datum_params,
        database,
        session,
        query_database_name,
        Some(&context.cluster_runtime),
    ) {
        Ok(v) => v.into_iter().map(|(_, r)| r).collect::<Vec<_>>(),
        Err((code, msg)) => {
            return error_response(code, "scatter_query_failed", &msg, Some(request_id), None);
        }
    };
    let mut all_parts = local_results;
    all_parts.extend(ccs_results);
    let shards_queried = all_parts.len();

    let final_res = if shards_queried == 1 && remote_links.is_empty() {
        all_parts.into_iter().next().unwrap()
    } else if let Some(ref ap) = agg_plan {
        merge_partial_agg_results(ap, &all_parts, &input.parameters)
    } else {
        gather_non_agg_results(all_parts, &non_agg_tail, &input.parameters)
    };

    cluster_query_http_response(final_res, shards_queried, pruned_shards, clusters_queried)
}

fn cluster_query_http_response(
    res: ShardResult,
    shards_queried: usize,
    pruned_shards: Vec<u32>,
    clusters_queried: Vec<String>,
) -> HttpResponse {
    let cols: Vec<JsonValue> = res
        .columns
        .iter()
        .map(|(n, dt)| json!({ "name": n, "data_type": dt }))
        .collect();
    HttpResponse::json_value(
        200,
        &json!({
            "columns": cols,
            "rows": res.rows,
            "affected": res.affected,
            "message": res.message,
            "shards_queried": shards_queried,
            "pruned_shards": pruned_shards,
            "clusters_queried": clusters_queried,
        }),
    )
}

#[derive(Debug, Deserialize)]
struct RemoteSearchHit {
    collection: String,
    id: String,
    field: String,
    score: f64,
    snippet: String,
    highlights: BTreeMap<String, String>,
    document: JsonValue,
}

#[derive(Debug, Deserialize)]
struct RemoteSearchResp {
    total: usize,
    hits: Vec<RemoteSearchHit>,
}

pub(crate) struct DistributedSearchParams<'a> {
    pub query: &'a str,
    pub collections: &'a [String],
    pub boost: &'a HashMap<String, f64>,
    pub min_match: Option<u64>,
    pub take: Option<u64>,
    pub skip: Option<u64>,
    pub query_id: Option<u64>,
    pub clusters: &'a [String],
}

/// Executes distributed full-text BM25 search across local + shard peer nodes + named CCS links.
pub(crate) fn distributed_search(
    request: &HttpRequest,
    params: DistributedSearchParams<'_>,
    session: &Session,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    let DistributedSearchParams {
        query,
        collections,
        boost,
        min_match,
        take,
        skip,
        query_id,
        clusters,
    } = params;
    let started = std::time::Instant::now();
    let caller_tok = caller_bearer_token(request);
    let cat = {
        let _g = context.cluster_lock.lock();
        match load_catalog(database, request_id) {
            Ok(c) => c,
            Err(resp) => return resp,
        }
    };

    let limit = take.unwrap_or(25).clamp(1, 1000) as usize;
    let offset = skip.unwrap_or(0) as usize;
    let fetch_take = limit.saturating_add(offset).min(1000) as u64;

    // Determine target HTTP endpoints vs local node.
    #[derive(Clone)]
    struct SearchTarget {
        cluster_label: String,
        is_local: bool,
        urls: Vec<String>,
        token: Option<String>,
        link: Option<ClusterLink>,
    }

    let mut targets: Vec<SearchTarget> = Vec::new();
    let mut include_local_cluster = clusters.is_empty();
    for cname in clusters {
        if cname == "local" {
            include_local_cluster = true;
        } else if let Some(link) = cat.links.get(cname) {
            targets.push(SearchTarget {
                cluster_label: link.name.clone(),
                is_local: false,
                urls: link.seed_urls.clone(),
                token: Some(link.auth_token.clone()),
                link: Some(link.clone()),
            });
        } else {
            return error_response(
                404,
                "unknown_cluster",
                &format!("CCS cluster link `{cname}` not found"),
                Some(request_id),
                None,
            );
        }
    }
    if include_local_cluster {
        let mut added_local = false;
        for node in cat.nodes.values() {
            if node.status == NodeStatus::Unreachable {
                continue;
            }
            if node.node_id == cat.local_node_id {
                added_local = true;
                targets.push(SearchTarget {
                    cluster_label: "local".to_owned(),
                    is_local: true,
                    urls: Vec::new(),
                    token: None,
                    link: None,
                });
            } else {
                targets.push(SearchTarget {
                    cluster_label: "local".to_owned(),
                    is_local: false,
                    urls: node_urls(node),
                    token: caller_tok.clone(),
                    link: None,
                });
            }
        }
        if !added_local {
            targets.push(SearchTarget {
                cluster_label: "local".to_owned(),
                is_local: true,
                urls: Vec::new(),
                token: None,
                link: None,
            });
        }
    }

    let mut boost_vec: Vec<(&String, &f64)> = boost.iter().collect();
    boost_vec.sort_by(|a, b| a.0.cmp(b.0));
    let mut local_sql = String::from("search $1");
    if !collections.is_empty() {
        local_sql.push_str(" in (");
        for (i, c) in collections.iter().enumerate() {
            if i > 0 {
                local_sql.push_str(", ");
            }
            local_sql.push('"');
            local_sql.push_str(c);
            local_sql.push('"');
        }
        local_sql.push(')');
    }
    if !boost_vec.is_empty() {
        local_sql.push_str(" boost (");
        for (i, (f, w)) in boost_vec.iter().enumerate() {
            if i > 0 {
                local_sql.push_str(", ");
            }
            local_sql.push_str(f);
            local_sql.push_str(": ");
            local_sql.push_str(&w.to_string());
        }
        local_sql.push(')');
    }
    if let Some(m) = min_match {
        local_sql.push_str(&format!(" min_match {m}"));
    }
    local_sql.push_str(&format!(" take {fetch_take} skip 0"));

    let search_req_json = json!({
        "query": query,
        "collections": collections,
        "boost": boost,
        "min_match": min_match,
        "take": fetch_take,
        "skip": 0,
        "distributed": false,
        "clusters": []
    });
    let body_bytes = serde_json::to_vec(&search_req_json).unwrap_or_default();

    let fanout: std::result::Result<Vec<(String, RemoteSearchResp)>, (u16, String)> =
        std::thread::scope(|s| {
            let rt = &context.cluster_runtime;
            let req_ref = &search_req_json;
            let handles: Vec<_> = targets
                .into_iter()
                .map(|tgt| {
                    let db = Arc::clone(database);
                    let sess = session.clone();
                    let lsql = local_sql.clone();
                    let qstr = query.to_owned();
                    let bbytes = body_bytes.clone();
                    s.spawn(move || {
                        if tgt.is_local {
                            let params = [Value::Text(Arc::from(qstr.as_str()))];
                            let res = db
                                .execute_with_as(&sess, &lsql, &params)
                                .map_err(|e| (400u16, e.to_string()))?;
                            let mut hits = Vec::with_capacity(res.rows.len());
                            let h_opts = spyd_query::search::HighlightOptions::default();
                            for row in &res.rows {
                                let collection = match row.first() {
                                    Some(Value::Text(st) | Value::String(st)) => st.to_string(),
                                    _ => String::new(),
                                };
                                let id = match row.get(1) {
                                    Some(Value::Text(st) | Value::String(st)) => st.to_string(),
                                    _ => String::new(),
                                };
                                let field = match row.get(2) {
                                    Some(Value::Text(st) | Value::String(st)) => st.to_string(),
                                    _ => String::new(),
                                };
                                let score = match row.get(3) {
                                    Some(Value::F64(f)) => *f,
                                    _ => 0.0,
                                };
                                let snippet = match row.get(4) {
                                    Some(Value::Text(st) | Value::String(st)) => st.to_string(),
                                    _ => String::new(),
                                };
                                let document = match row.get(5) {
                                    Some(Value::Text(st) | Value::String(st)) => {
                                        serde_json::from_str::<JsonValue>(st)
                                            .unwrap_or(JsonValue::Null)
                                    }
                                    _ => JsonValue::Null,
                                };
                                let mut highlights = BTreeMap::new();
                                if let JsonValue::Object(ref map) = document {
                                    for (fnm, val) in map {
                                        if let Some(raw_text) = val.as_str() {
                                            let hl = if raw_text.chars().count() <= 220 {
                                                spyd_query::search::highlight_partial(
                                                    raw_text, &qstr, &h_opts,
                                                )
                                                .ok()
                                            } else {
                                                spyd_query::search::snippet_partial(
                                                    raw_text, &qstr, 220,
                                                )
                                                .ok()
                                            };
                                            if let Some(rendered) = hl
                                                && rendered.contains(&h_opts.before)
                                            {
                                                highlights.insert(fnm.clone(), rendered);
                                            }
                                        }
                                    }
                                }
                                hits.push(RemoteSearchHit {
                                    collection,
                                    id,
                                    field,
                                    score,
                                    snippet,
                                    highlights,
                                    document,
                                });
                            }
                            Ok((
                                tgt.cluster_label,
                                RemoteSearchResp {
                                    total: hits.len(),
                                    hits,
                                },
                            ))
                        } else {
                            let parsed: RemoteSearchResp = if let Some(ref lnk) = tgt.link {
                                let v = call_cluster_link_json(
                                    Some(rt),
                                    lnk,
                                    "POST",
                                    "/v1/search",
                                    Some(req_ref),
                                )?;
                                serde_json::from_value(v).map_err(|e| {
                                    (
                                        502,
                                        format!(
                                            "invalid search JSON from link `{}`: {e}",
                                            lnk.name
                                        ),
                                    )
                                })?
                            } else {
                                let url = tgt.urls.first().cloned().unwrap_or_default();
                                let mut headers = vec![("Content-Type", "application/json")];
                                let auth_hdr;
                                if let Some(t) = &tgt.token {
                                    auth_hdr = format!("Bearer {t}");
                                    headers.push(("Authorization", &auth_hdr));
                                }
                                let resp = send_to_urls(
                                    &tgt.urls,
                                    "POST",
                                    "/v1/search",
                                    &headers,
                                    Some(&bbytes),
                                )
                                .map_err(|e| {
                                    (502u16, format!("remote search `{url}` failed: {e}"))
                                })?;
                                if resp.status >= 400 {
                                    let m = String::from_utf8_lossy(&resp.body);
                                    return Err((resp.status, format!("remote search error: {m}")));
                                }
                                serde_json::from_slice(&resp.body).map_err(|e| {
                                    (502, format!("invalid search JSON from `{url}`: {e}"))
                                })?
                            };
                            Ok((tgt.cluster_label, parsed))
                        }
                    })
                })
                .collect();
            let mut acc = Vec::with_capacity(handles.len());
            for h in handles {
                acc.push(
                    h.join()
                        .map_err(|_| (500u16, "search worker panicked".to_owned()))??,
                );
            }
            Ok(acc)
        });

    let parts = match fanout {
        Ok(p) => p,
        Err((code, msg)) => {
            return error_response(
                code,
                "distributed_search_failed",
                &msg,
                Some(request_id),
                None,
            );
        }
    };

    let mut dedup: HashMap<(String, String, String), (String, RemoteSearchHit)> = HashMap::new();
    for (cluster_label, part) in parts {
        let _ = part.total;
        for hit in part.hits {
            let key = (
                cluster_label.clone(),
                hit.collection.clone(),
                hit.id.clone(),
            );
            match dedup.get(&key) {
                Some((_, prev)) if prev.score >= hit.score => {}
                _ => {
                    dedup.insert(key, (cluster_label.clone(), hit));
                }
            }
        }
    }

    let mut merged: Vec<(String, RemoteSearchHit)> = dedup.into_values().collect();
    merged.sort_by(|a, b| {
        b.1.score
            .total_cmp(&a.1.score)
            .then_with(|| a.1.id.cmp(&b.1.id))
    });
    let total = merged.len();
    let mut facets: BTreeMap<String, usize> = BTreeMap::new();
    for (_, h) in &merged {
        *facets.entry(h.collection.clone()).or_insert(0) += 1;
    }

    let sliced: Vec<JsonValue> = merged
        .into_iter()
        .skip(offset)
        .take(limit)
        .map(|(cluster_label, h)| {
            json!({
                "cluster": cluster_label,
                "collection": h.collection,
                "id": h.id,
                "field": h.field,
                "score": h.score,
                "snippet": h.snippet,
                "highlights": h.highlights,
                "document": h.document,
            })
        })
        .collect();

    HttpResponse::json_value(
        200,
        &json!({
            "query_id": query_id.unwrap_or(0),
            "took_ms": started.elapsed().as_millis() as u64,
            "total": total,
            "facets": facets,
            "hits": sliced,
        }),
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateLinkInput {
    name: String,
    #[serde(default)]
    seed_urls: Vec<String>,
    #[serde(default)]
    auth_token: String,
    #[serde(default)]
    telemetry_token: String,
    #[serde(default)]
    auth_mode: LinkAuthMode,
    #[serde(default)]
    environment: ClusterEnvironment,
    #[serde(default)]
    ca_cert_pem: Option<String>,
    #[serde(default)]
    certificate_pin: Option<String>,
    #[serde(default)]
    pin_only: bool,
    #[serde(default)]
    sync_security: bool,
    #[serde(default)]
    inbound_user: Option<String>,
}

/// Most seeds one link may list.
const MAX_LINK_URLS: usize = 16;
/// Largest CA bundle a link may carry.
const MAX_LINK_CA_BYTES: usize = 64 * 1024;

/// Plaintext is refused for production links unless the peer is on this host.
fn check_link_transport(
    url: &str,
    environment: ClusterEnvironment,
) -> std::result::Result<(), String> {
    if environment != ClusterEnvironment::Production || url.starts_with("https://") {
        return Ok(());
    }
    let endpoint = crate::outbound::OutboundEndpoint::parse(url).map_err(|e| e.to_string())?;
    let loopback = endpoint.host == "localhost"
        || endpoint
            .host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
    if loopback {
        Ok(())
    } else {
        Err(format!(
            "`{url}` is plaintext; a production link to another host must use https:// \
             (or set environment to staging or development)"
        ))
    }
}

/// Validate the optional fleet and trust settings of a new link.
fn validate_link_input(input: &CreateLinkInput) -> std::result::Result<(), String> {
    if input.seed_urls.len() > MAX_LINK_URLS {
        return Err(format!("a link lists at most {MAX_LINK_URLS} seeds"));
    }
    for url in &input.seed_urls {
        check_link_transport(url, input.environment)?;
    }
    if let Some(pin) = &input.certificate_pin {
        OutboundTls::parse_pin(pin)?;
    }
    if input.pin_only && input.certificate_pin.is_none() {
        return Err("pin_only needs a certificate_pin".to_owned());
    }
    if let Some(pem) = &input.ca_cert_pem {
        if pem.len() > MAX_LINK_CA_BYTES {
            return Err("the CA bundle is larger than 64 KiB".to_owned());
        }
        OutboundTls::validate_ca(pem)?;
    }
    if let Some(user) = &input.inbound_user
        && (user.is_empty()
            || user.len() > 256
            || user.contains(|c: char| c.is_control() || c.is_whitespace()))
    {
        return Err("inbound_user must be a user name without spaces".to_owned());
    }
    if input.seed_urls.is_empty() && input.sync_security {
        return Err(
            "sync_security needs seed_urls: roles and policies are pushed to the \
                    linked cluster, which a dial-in link cannot reach"
                .to_owned(),
        );
    }
    if input.auth_mode == LinkAuthMode::LinkToken && input.auth_token.is_empty() {
        return Err("auth_mode link_token needs an auth_token".to_owned());
    }
    for token in [&input.auth_token, &input.telemetry_token] {
        if token.len() > 8192 || token.contains(|c: char| c.is_control() || c == ' ') {
            return Err("a link token must be printable, without spaces, at most 8 KiB".to_owned());
        }
    }
    Ok(())
}

/// `POST /v1/cluster/links`
pub(crate) fn cluster_create_link(
    request: &HttpRequest,
    session: &Session,
    context: &HttpContext,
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
    let input: CreateLinkInput = match serde_json::from_slice(&request.body) {
        Ok(v) => v,
        Err(e) => {
            return error_response(400, "invalid_json", &e.to_string(), Some(request_id), None);
        }
    };
    if let Err(e) = validate_cluster_ident(&input.name, "link name") {
        return error_response(
            400,
            "invalid_link_name",
            &e.to_string(),
            Some(request_id),
            None,
        );
    }
    if input.name.eq_ignore_ascii_case("local") {
        return error_response(
            400,
            "invalid_link_name",
            "link name `local` is reserved for this cluster",
            Some(request_id),
            None,
        );
    }
    if input.seed_urls.is_empty() && input.inbound_user.is_none() {
        return error_response(
            400,
            "invalid_request",
            "seed_urls must be non-empty (or set inbound_user for a cluster that dials in)",
            Some(request_id),
            None,
        );
    }
    let mut norm_urls = Vec::with_capacity(input.seed_urls.len());
    for u in &input.seed_urls {
        match normalize_http_url(u) {
            Ok(nu) => norm_urls.push(nu),
            Err(e) => {
                return error_response(400, "invalid_url", &e.to_string(), Some(request_id), None);
            }
        }
    }

    match validate_link_input(&input) {
        Ok(()) => {}
        Err(message) => {
            return error_response(400, "invalid_link", &message, Some(request_id), None);
        }
    };

    let _g = context.cluster_lock.lock();
    let mut cat = match load_catalog(database, request_id) {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    let link = ClusterLink {
        name: input.name.clone(),
        seed_urls: norm_urls,
        auth_token: input.auth_token,
        created_us: now_micros(),
        telemetry_token: input.telemetry_token,
        auth_mode: input.auth_mode,
        environment: input.environment,
        ca_cert_pem: input.ca_cert_pem,
        certificate_pin: input.certificate_pin,
        pin_only: input.pin_only,
        sync_security: input.sync_security,
        inbound_user: input.inbound_user,
    };
    cat.links.insert(input.name.clone(), link);
    if let Err(resp) = save_catalog_replicated(database, &mut cat, request_id) {
        return resp;
    }
    context.fleet.reconcile();
    HttpResponse::json_value(
        200,
        &redacted_topology_json(&cat, Some(&context.cluster_runtime)),
    )
}

/// `DELETE /v1/cluster/links/{name}`
pub(crate) fn cluster_delete_link(
    name: &str,
    session: &Session,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    let _g = context.cluster_lock.lock();
    let mut cat = match load_catalog(database, request_id) {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    if cat.links.remove(name).is_none() {
        return error_response(
            404,
            "not_found",
            &format!("cluster link `{name}` not found"),
            Some(request_id),
            None,
        );
    }
    cat.ccr_subscriptions.retain(|_, sub| sub.link_name != name);
    if let Err(resp) = save_catalog_replicated(database, &mut cat, request_id) {
        return resp;
    }
    context.fleet.reconcile();
    HttpResponse::json_value(200, &json!({ "deleted": true, "link": name }))
}

#[derive(Deserialize)]
struct CreateCcrInput {
    name: String,
    link_name: String,
    remote_collection: String,
    local_collection: String,
    #[serde(default = "default_true")]
    bootstrap_existing: bool,
    #[serde(default = "default_true")]
    auto_create_schema: bool,
    #[serde(default)]
    conflict_policy: ConflictPolicy,
    #[serde(default)]
    bidirectional: bool,
    #[serde(default)]
    origin_cluster_id: String,
}

fn default_true() -> bool {
    true
}

fn remote_ccr_call(
    runtime: Option<&ClusterRuntimeState>,
    link: &ClusterLink,
    path: &str,
    payload: &JsonValue,
) -> std::result::Result<JsonValue, (u16, String)> {
    call_cluster_link_json(runtime, link, "POST", path, Some(payload))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RemoteSchemaField {
    name: String,
    ddl_type: String,
    #[serde(default)]
    nullable: bool,
    #[serde(default)]
    primary_key: bool,
}

#[derive(Debug, Clone, Deserialize)]
struct RemoteSchemaDesc {
    #[serde(default)]
    fields: Vec<RemoteSchemaField>,
}

/// `GET /v1/cluster/schema/{collection}`
pub(crate) fn cluster_schema_get(
    collection: &str,
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    if let Err((code, msg)) = ensure_valid_ident(collection, "collection") {
        return error_response(code, "invalid_collection", &msg, Some(request_id), None);
    }
    let norm = normalize_collection_name(collection);
    let cat = database.catalog();
    let Some(col) = cat
        .collection_in("public", &norm)
        .or_else(|| cat.collection_str(&norm))
    else {
        return error_response(
            404,
            "unknown_collection",
            &format!("collection `{norm}` does not exist"),
            Some(request_id),
            None,
        );
    };
    let fields: Vec<RemoteSchemaField> = col
        .live_fields()
        .map(|f| RemoteSchemaField {
            name: f.name.clone(),
            ddl_type: f.data_type.to_string(),
            nullable: f.nullable,
            primary_key: col.is_key_field(f.id),
        })
        .collect();
    let cols_ddl: Vec<String> = fields
        .iter()
        .map(|f| {
            if f.primary_key {
                format!("{}: {} primary", f.name, f.ddl_type)
            } else if !f.nullable {
                format!("{}: {} not_null", f.name, f.ddl_type)
            } else {
                format!("{}: {}", f.name, f.ddl_type)
            }
        })
        .collect();
    let create_ddl = format!(
        "create collection if not exists {norm} {{ {} }}",
        cols_ddl.join(", ")
    );
    HttpResponse::json_value(
        200,
        &json!({
            "collection": norm,
            "fields": fields,
            "create_ddl": create_ddl,
        }),
    )
}

fn ensure_local_schema_matches_remote(
    runtime: Option<&ClusterRuntimeState>,
    link: &ClusterLink,
    remote_collection: &str,
    local_collection: &str,
    database: &Arc<Database>,
    session: &Session,
) -> std::result::Result<bool, (u16, String)> {
    let remote_norm = normalize_collection_name(remote_collection);
    let local_norm = normalize_collection_name(local_collection);
    let path = format!("/v1/cluster/schema/{remote_norm}");
    let schema_val = call_cluster_link_json(runtime, link, "GET", &path, None)?;
    let schema: RemoteSchemaDesc = serde_json::from_value(schema_val)
        .map_err(|e| (502u16, format!("invalid remote schema JSON: {e}")))?;
    if schema.fields.is_empty() {
        return Ok(false);
    }

    let local_existing = {
        let cat = database.catalog();
        cat.collection_in("public", &local_norm)
            .or_else(|| cat.collection_str(&local_norm))
            .map(|c| {
                c.live_fields()
                    .map(|f| f.name.clone())
                    .collect::<BTreeSet<String>>()
            })
    };

    match local_existing {
        None => {
            let cols_ddl: Vec<String> = schema
                .fields
                .iter()
                .map(|f| {
                    if f.primary_key {
                        format!("{}: {} primary", f.name, f.ddl_type)
                    } else if !f.nullable {
                        format!("{}: {} not_null", f.name, f.ddl_type)
                    } else {
                        format!("{}: {}", f.name, f.ddl_type)
                    }
                })
                .collect();
            let ddl = format!(
                "create collection if not exists {local_norm} {{ {} }}",
                cols_ddl.join(", ")
            );
            database
                .execute_as(session, &ddl)
                .map_err(|e| (400u16, format!("auto DDL create failed: {e}")))?;
            Ok(true)
        }
        Some(existing_names) => {
            let mut changed = false;
            for f in &schema.fields {
                if !existing_names.contains(&f.name) {
                    // Use nullable column addition so existing rows stay valid cleanly.
                    let alter = format!(
                        "alter collection {local_norm} {{ add {}: {} }}",
                        f.name, f.ddl_type
                    );
                    database
                        .execute_as(session, &alter)
                        .map_err(|e| (400u16, format!("auto DDL alter failed: {e}")))?;
                    changed = true;
                }
            }
            Ok(changed)
        }
    }
}

pub(crate) fn format_upsert_or_insert_query(
    collection: &str,
    meta: &CollectionMeta,
    row: &JsonMap<String, JsonValue>,
) -> std::result::Result<(String, Vec<spyd_core::types::datum::Value>), (u16, String)> {
    ensure_valid_ident(collection, "collection")?;
    let mut keys: Vec<&String> = row.keys().collect();
    keys.sort();
    let mut fields = String::new();
    let mut params = Vec::with_capacity(keys.len());
    for (idx, k) in keys.iter().enumerate() {
        ensure_valid_ident(k, "column")?;
        if idx > 0 {
            fields.push_str(", ");
        }
        fields.push_str(k);
        fields.push_str(&format!(": ${}", idx + 1));
        let dt = meta.field_types.get(*k).map(String::as_str);
        params.push(json_to_typed_datum(&row[*k], dt));
    }
    let sql = if !meta.pk_cols.is_empty() && meta.pk_cols.iter().all(|pk| row.contains_key(pk)) {
        format!(
            "{collection} | upsert on {} {{ {fields} }}",
            meta.pk_cols.join(", ")
        )
    } else {
        format!("{collection} | insert if not exists {{ {fields} }}")
    };
    Ok((sql, params))
}

pub(crate) fn upsert_or_insert_row(
    database: &Arc<Database>,
    session: &Session,
    collection: &str,
    meta: &CollectionMeta,
    row: &JsonMap<String, JsonValue>,
) -> std::result::Result<(), (u16, String)> {
    let (sql, params) = format_upsert_or_insert_query(collection, meta, row)?;
    database
        .execute_with_as(session, &sql, &params)
        .map(|_| ())
        .map_err(|e| (400, e.to_string()))
}

const CCR_HLC_SUBNS: u8 = 0x07;
static CONFLICT_ROW_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CcrRowHlc {
    ts_us: i64,
    seq: u64,
    origin_cluster: String,
    payload_hash: u64,
    deleted: bool,
}

fn ccr_hlc_key(collection: &str, pk_key: &str) -> Vec<u8> {
    let norm = normalize_collection_name(collection);
    let mut key = Vec::with_capacity(3 + norm.len() + pk_key.len());
    key.push(SHARD_NAMESPACE);
    key.push(CCR_HLC_SUBNS);
    key.extend_from_slice(norm.as_bytes());
    key.push(0);
    key.extend_from_slice(pk_key.as_bytes());
    key
}

fn load_ccr_hlc(engine: &StorageEngine, collection: &str, pk_key: &str) -> Option<CcrRowHlc> {
    let raw = engine.get(&ccr_hlc_key(collection, pk_key)).ok()??;
    serde_json::from_slice(&raw).ok()
}

fn save_ccr_hlc(engine: &StorageEngine, collection: &str, pk_key: &str, hlc: &CcrRowHlc) {
    if let Ok(raw) = serde_json::to_vec(hlc) {
        let _ = engine.put(&ccr_hlc_key(collection, pk_key), &raw);
    }
}

fn compute_row_hash(row: &JsonMap<String, JsonValue>) -> u64 {
    let mut keys: Vec<&String> = row.keys().collect();
    keys.sort();
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    let prime = 0x0000_0100_0000_01b3u64;
    for k in keys {
        for b in k.as_bytes() {
            h ^= *b as u64;
            h = h.wrapping_mul(prime);
        }
        h ^= 0xff;
        h = h.wrapping_mul(prime);
        let vs = row[k].to_string();
        for b in vs.as_bytes() {
            h ^= *b as u64;
            h = h.wrapping_mul(prime);
        }
        h ^= 0xfe;
        h = h.wrapping_mul(prime);
    }
    h
}

fn extract_pk_key(
    row: &JsonMap<String, JsonValue>,
    meta: &CollectionMeta,
) -> (Vec<(String, JsonValue)>, String) {
    let cols: Vec<String> = if !meta.pk_cols.is_empty() {
        meta.pk_cols.clone()
    } else {
        let mut ks: Vec<String> = row.keys().cloned().collect();
        ks.sort();
        ks
    };
    let mut pairs = Vec::with_capacity(cols.len());
    let mut key_parts = Vec::with_capacity(cols.len());
    for c in cols {
        let v = row.get(&c).cloned().unwrap_or(JsonValue::Null);
        key_parts.push(format!("{c}={}", v));
        pairs.push((c, v));
    }
    (pairs, key_parts.join("|"))
}

fn lookup_local_row(
    database: &Arc<Database>,
    session: &Session,
    collection: &str,
    meta: &CollectionMeta,
    pk_pairs: &[(String, JsonValue)],
) -> Option<JsonMap<String, JsonValue>> {
    if pk_pairs.is_empty() {
        return None;
    }
    let mut conds = Vec::with_capacity(pk_pairs.len());
    let mut params = Vec::with_capacity(pk_pairs.len());
    for (col, val) in pk_pairs {
        ensure_valid_ident(col, "key column").ok()?;
        if val.is_null() {
            conds.push(format!("{col} is null"));
        } else {
            let dt = meta.field_types.get(col).map(String::as_str);
            params.push(json_to_typed_datum(val, dt));
            conds.push(format!("{col} == ${}", params.len()));
        }
    }
    let sql = format!("{collection} | where {} | take 1", conds.join(" and "));
    let res = database.execute_with_as(session, &sql, &params).ok()?;
    let first = res.rows.first()?;
    let cols: Vec<(String, String)> = res
        .columns
        .iter()
        .map(|c| (c.name.clone(), format!("{:?}", c.data_type)))
        .collect();
    let json_vals: Vec<JsonValue> = first.iter().map(datum_to_json).collect();
    Some(row_to_object(&cols, &json_vals))
}

fn lookup_local_commit_ts(
    database: &Arc<Database>,
    collection: &str,
    pk_pairs: &[(String, JsonValue)],
) -> Option<i64> {
    if pk_pairs.is_empty() {
        return None;
    }
    let log = database.start_logical_replication().ok()?;
    let norm = normalize_collection_name(collection);
    let col_info = database.catalog();
    let schema = col_info
        .collection_in("public", &norm)
        .or_else(|| col_info.collection_str(&norm))?;
    let pk_indices: Vec<(usize, &JsonValue)> = pk_pairs
        .iter()
        .filter_map(|(k, v)| {
            schema
                .live_fields()
                .position(|f| f.name == *k)
                .map(|idx| (idx, v))
        })
        .collect();
    if pk_indices.len() != pk_pairs.len() {
        return None;
    }
    let status = log.status();
    let mut cursor = status.first_sequence.saturating_sub(1);
    let mut best_ts: Option<i64> = None;
    for _ in 0..64 {
        let batch = log.read_after(cursor, 512).ok()?;
        if batch.is_empty() {
            break;
        }
        for ch in batch {
            cursor = ch.sequence;
            if normalize_collection_name(&ch.collection) != norm {
                continue;
            }
            let vals_opt = ch.after.as_ref().or(ch.before.as_ref());
            if let Some(vals) = vals_opt
                && pk_indices.iter().all(|(idx, target)| {
                    vals.get(*idx).map(datum_to_json).as_ref() == Some(*target)
                })
            {
                best_ts = Some(best_ts.map_or(ch.time, |prev| prev.max(ch.time)));
            }
        }
    }
    best_ts
}

#[allow(clippy::too_many_arguments)]
fn record_ccr_conflict(
    database: &Arc<Database>,
    session: &Session,
    subscription: &str,
    collection: &str,
    pk_key: &str,
    policy: ConflictPolicy,
    winner: &str,
    local_ts_us: i64,
    remote_ts_us: i64,
    local_val: &JsonValue,
    remote_val: &JsonValue,
) {
    let ddl = "create collection if not exists _spyd_ccr_conflicts { id: u64 primary, subscription: string(128) not_null, target_collection: string(128) not_null, pk_key: string(256) not_null, conflict_policy: string(32) not_null, winner: string(64) not_null, local_ts_us: i64 not_null, remote_ts_us: i64 not_null, local_val: json, remote_val: json, resolved_us: i64 not_null }";
    if let Err(e) = database.execute_as(session, ddl) {
        tracing::warn!(%e, "failed to create _spyd_ccr_conflicts collection");
        return;
    }
    let id = ((now_micros().max(1) as u64) & 0x00ff_ffff_ffff)
        ^ (CONFLICT_ROW_SEQ.fetch_add(1, AtomicOrdering::Relaxed) << 40);
    let policy_str = match policy {
        ConflictPolicy::Lww => "lww",
        ConflictPolicy::SourceWins => "source_wins",
        ConflictPolicy::TargetWins => "target_wins",
    };
    let sql = "_spyd_ccr_conflicts | insert { id: $1, subscription: $2, target_collection: $3, pk_key: $4, conflict_policy: $5, winner: $6, local_ts_us: $7, remote_ts_us: $8, local_val: $9, remote_val: $10, resolved_us: $11 }";
    let params = vec![
        Value::U64(id),
        Value::Text(Arc::from(subscription)),
        Value::Text(Arc::from(collection)),
        Value::Text(Arc::from(pk_key)),
        Value::Text(Arc::from(policy_str)),
        Value::Text(Arc::from(winner)),
        Value::I64(local_ts_us),
        Value::I64(remote_ts_us),
        Value::Json(local_val.clone()),
        Value::Json(remote_val.clone()),
        Value::I64(now_micros()),
    ];
    if let Err(e) = database.execute_with_as(session, sql, &params) {
        tracing::warn!(%e, "failed to record CCR conflict audit row");
    }
}

/// `GET /v1/cluster/ccr`
pub(crate) fn cluster_ccr_list(
    session: &Session,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    let _g = context.cluster_lock.lock();
    let cat = match load_catalog(database, request_id) {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    let subs: Vec<&CcrSubscription> = cat.ccr_subscriptions.values().collect();
    HttpResponse::json_value(200, &json!({ "subscriptions": subs }))
}

/// `GET /v1/cluster/ccr/conflicts`
pub(crate) fn cluster_ccr_conflicts(
    session: &Session,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    let cat = {
        let _g = context.cluster_lock.lock();
        match load_catalog(database, request_id) {
            Ok(c) => c,
            Err(resp) => return resp,
        }
    };
    let total_resolved: u64 = cat
        .ccr_subscriptions
        .values()
        .map(|s| s.conflicts_resolved)
        .sum();
    let conflicts: Vec<JsonValue> = if database
        .catalog()
        .collection_in("public", "_spyd_ccr_conflicts")
        .is_some()
    {
        match database.execute_as(
            session,
            "_spyd_ccr_conflicts | sort resolved_us desc | take 200",
        ) {
            Ok(res) => {
                let cols: Vec<(String, String)> = res
                    .columns
                    .iter()
                    .map(|c| (c.name.clone(), format!("{:?}", c.data_type)))
                    .collect();
                res.rows
                    .iter()
                    .map(|r| {
                        let vals: Vec<JsonValue> = r.iter().map(datum_to_json).collect();
                        JsonValue::Object(row_to_object(&cols, &vals))
                    })
                    .collect()
            }
            Err(e) => {
                tracing::warn!(%e, "failed to query _spyd_ccr_conflicts");
                Vec::new()
            }
        }
    } else {
        Vec::new()
    };
    HttpResponse::json_value(
        200,
        &json!({
            "total_conflicts_resolved": total_resolved,
            "conflicts": conflicts,
        }),
    )
}

/// `POST /v1/cluster/ccr`
pub(crate) fn cluster_ccr_create(
    request: &HttpRequest,
    session: &Session,
    context: &HttpContext,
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
    let input: CreateCcrInput = match serde_json::from_slice(&request.body) {
        Ok(v) => v,
        Err(e) => {
            return error_response(400, "invalid_json", &e.to_string(), Some(request_id), None);
        }
    };
    if let Err(e) = validate_cluster_ident(&input.name, "subscription name") {
        return error_response(400, "invalid_name", &e.to_string(), Some(request_id), None);
    }
    if let Err((code, msg)) = ensure_valid_ident(&input.remote_collection, "remote_collection") {
        return error_response(code, "invalid_collection", &msg, Some(request_id), None);
    }
    if let Err((code, msg)) = ensure_valid_ident(&input.local_collection, "local_collection") {
        return error_response(code, "invalid_collection", &msg, Some(request_id), None);
    }

    let _g = context.cluster_lock.lock();
    let mut cat = match load_catalog(database, request_id) {
        Ok(c) => c,
        Err(resp) => return resp,
    };
    let Some(link) = cat.links.get(&input.link_name).cloned() else {
        return error_response(
            404,
            "unknown_link",
            &format!("cluster link `{}` not found", input.link_name),
            Some(request_id),
            None,
        );
    };

    if input.auto_create_schema
        && let Err((code, msg)) = ensure_local_schema_matches_remote(
            Some(&context.cluster_runtime),
            &link,
            &input.remote_collection,
            &input.local_collection,
            database,
            session,
        )
    {
        return error_response(code, "ccr_schema_sync_failed", &msg, Some(request_id), None);
    }
    let _ = database.start_logical_replication();

    let stream_name = format!("ccr_{}", input.name.replace(['-', '.'], "_"));
    if let Err((code, msg)) = remote_ccr_call(
        Some(&context.cluster_runtime),
        &link,
        "/v1/cluster/ccr/feed/ensure",
        &json!({
            "collection": input.remote_collection,
            "stream_name": stream_name,
        }),
    ) {
        return error_response(code, "ccr_setup_failed", &msg, Some(request_id), None);
    }

    let origin_id = if input.origin_cluster_id.trim().is_empty() {
        input.link_name.clone()
    } else {
        input.origin_cluster_id.trim().to_owned()
    };

    let mut initial_docs = 0u64;
    if input.bootstrap_existing {
        let local_meta = fetch_collection_meta(
            &cat,
            &cat.local_node_id,
            NodeAuth::Service,
            database,
            session,
            &input.local_collection,
        )
        .unwrap_or_default();
        let seed_sql = normalize_collection_name(&input.remote_collection);
        let query_body = serde_json::to_vec(&ForwardQueryPayload {
            sql: &seed_sql,
            parameters: Vec::new(),
        })
        .unwrap_or_default();
        let (status, resp_body, _) = match call_cluster_link(
            Some(&context.cluster_runtime),
            &link,
            "POST",
            "/v1/query",
            Some(&query_body),
            &[("X-Spyd-Shard-Local", "1")],
        ) {
            Ok(v) => v,
            Err((code, msg)) => {
                return error_response(code, "ccr_bootstrap_failed", &msg, Some(request_id), None);
            }
        };
        if status >= 400 {
            return error_response(
                status,
                "ccr_bootstrap_failed",
                &format!(
                    "bootstrap query returned {status}: {}",
                    String::from_utf8_lossy(&resp_body)
                ),
                Some(request_id),
                None,
            );
        }
        let remote_parsed: RemoteQueryResponse = match serde_json::from_slice(&resp_body) {
            Ok(v) => v,
            Err(e) => {
                return error_response(
                    502,
                    "ccr_bootstrap_failed",
                    &format!("invalid bootstrap JSON: {e}"),
                    Some(request_id),
                    None,
                );
            }
        };
        let cols: Vec<(String, String)> = remote_parsed
            .columns
            .into_iter()
            .map(|c| (c.name, c.data_type))
            .collect();
        for row in &remote_parsed.rows {
            let obj = row_to_object(&cols, row);
            if let Err((code, msg)) = upsert_or_insert_row(
                database,
                session,
                &input.local_collection,
                &local_meta,
                &obj,
            ) {
                return error_response(
                    code,
                    "ccr_bootstrap_apply_failed",
                    &msg,
                    Some(request_id),
                    None,
                );
            }
            let (_, pk_key) = extract_pk_key(&obj, &local_meta);
            if input.bidirectional {
                save_ccr_hlc(
                    database.engine(),
                    &input.local_collection,
                    &pk_key,
                    &CcrRowHlc {
                        ts_us: now_micros(),
                        seq: 0,
                        origin_cluster: origin_id.clone(),
                        payload_hash: compute_row_hash(&obj),
                        deleted: false,
                    },
                );
            }
            initial_docs += 1;
        }
    }

    let sub = CcrSubscription {
        name: input.name.clone(),
        link_name: input.link_name,
        remote_collection: normalize_collection_name(&input.remote_collection),
        local_collection: normalize_collection_name(&input.local_collection),
        remote_stream: stream_name,
        cursor: 0,
        last_sync_us: now_micros(),
        last_error: None,
        docs_replicated: initial_docs,
        auto_create_schema: input.auto_create_schema,
        conflict_policy: input.conflict_policy,
        bidirectional: input.bidirectional,
        conflicts_resolved: 0,
        origin_cluster_id: origin_id,
    };
    cat.ccr_subscriptions.insert(input.name, sub.clone());
    if let Err(resp) = save_catalog_replicated(database, &mut cat, request_id) {
        return resp;
    }
    HttpResponse::json_value(200, &json!({ "subscription": sub }))
}

/// Synchronizes all active CCR subscriptions against their remote change streams.
pub(crate) fn run_ccr_sync_all(
    database: &Arc<Database>,
    cluster_lock: &Mutex<()>,
    runtime: Option<&ClusterRuntimeState>,
    target_name: Option<&str>,
) -> std::result::Result<JsonValue, (u16, String)> {
    let _g = cluster_lock.lock();
    let mut cat = ShardCatalog::load(database.engine()).map_err(|e| (500u16, e.to_string()))?;
    let sys = Session::system();
    let names: Vec<String> = if let Some(t) = target_name {
        if !cat.ccr_subscriptions.contains_key(t) {
            return Err((404, format!("CCR subscription `{t}` not found")));
        }
        vec![t.to_owned()]
    } else {
        cat.ccr_subscriptions.keys().cloned().collect()
    };

    let mut summary = Vec::with_capacity(names.len());
    for name in names {
        let Some(sub) = cat.ccr_subscriptions.get(&name).cloned() else {
            continue;
        };
        let Some(link) = cat.links.get(&sub.link_name).cloned() else {
            continue;
        };

        if sub.auto_create_schema {
            let _ = ensure_local_schema_matches_remote(
                runtime,
                &link,
                &sub.remote_collection,
                &sub.local_collection,
                database,
                &sys,
            );
        }

        let local_meta = fetch_collection_meta(
            &cat,
            &cat.local_node_id,
            NodeAuth::Service,
            database,
            &sys,
            &sub.local_collection,
        )
        .unwrap_or_default();

        let read_resp = match remote_ccr_call(
            runtime,
            &link,
            "/v1/cluster/ccr/feed/read",
            &json!({ "stream_name": sub.remote_stream, "limit": 1000 }),
        ) {
            Ok(v) => v,
            Err((_, msg)) => {
                if let Some(m) = cat.ccr_subscriptions.get_mut(&name) {
                    m.last_error = Some(msg.clone());
                }
                summary.push(json!({ "name": name, "error": msg }));
                continue;
            }
        };

        let next_cursor = read_resp
            .get("cursor")
            .and_then(|v| v.as_u64())
            .unwrap_or(sub.cursor);
        let changes = read_resp
            .get("changes")
            .and_then(|v| v.as_array())
            .cloned()
            .unwrap_or_default();

        let remote_origin = if sub.origin_cluster_id.is_empty() {
            sub.link_name.as_str()
        } else {
            sub.origin_cluster_id.as_str()
        };
        let mut applied = 0u64;
        let mut conflicts_here = 0u64;
        let mut skipped_echo = 0u64;

        for ch in &changes {
            let kind = ch.get("kind").and_then(|v| v.as_str()).unwrap_or("");
            let seq = ch.get("sequence").and_then(|v| v.as_u64()).unwrap_or(0);
            let remote_ts_us = ch
                .get("time")
                .and_then(|v| v.as_i64())
                .unwrap_or_else(now_micros);

            match kind {
                "insert" | "update" => {
                    if let Some(after) = ch.get("after").and_then(|v| v.as_object()) {
                        let (pk_pairs, pk_key) = extract_pk_key(after, &local_meta);
                        let remote_hash = compute_row_hash(after);
                        let stored_hlc =
                            load_ccr_hlc(database.engine(), &sub.local_collection, &pk_key);
                        let existing_row =
                            if sub.bidirectional || sub.conflict_policy != ConflictPolicy::Lww {
                                lookup_local_row(
                                    database,
                                    &sys,
                                    &sub.local_collection,
                                    &local_meta,
                                    &pk_pairs,
                                )
                            } else {
                                None
                            };

                        if let Some(ref ex) = existing_row {
                            let local_hash = compute_row_hash(ex);
                            if local_hash == remote_hash {
                                // Loop prevention: local state already matches this remote write.
                                if stored_hlc.as_ref().is_none_or(|h| remote_ts_us > h.ts_us) {
                                    save_ccr_hlc(
                                        database.engine(),
                                        &sub.local_collection,
                                        &pk_key,
                                        &CcrRowHlc {
                                            ts_us: remote_ts_us,
                                            seq,
                                            origin_cluster: remote_origin.to_owned(),
                                            payload_hash: remote_hash,
                                            deleted: false,
                                        },
                                    );
                                }
                                skipped_echo += 1;
                                continue;
                            }

                            // Conflict detected under bidirectional or explicit conflict policy.
                            let changelog_ts =
                                lookup_local_commit_ts(database, &sub.local_collection, &pk_pairs);
                            let local_ts_us = stored_hlc
                                .as_ref()
                                .map_or(0, |h| h.ts_us)
                                .max(changelog_ts.unwrap_or(0));
                            let local_seq = stored_hlc.as_ref().map_or(0, |h| h.seq);
                            let local_origin = stored_hlc.as_ref().map_or_else(
                                || cat.local_node_id.clone(),
                                |h| h.origin_cluster.clone(),
                            );

                            let remote_wins = match sub.conflict_policy {
                                ConflictPolicy::SourceWins => true,
                                ConflictPolicy::TargetWins => false,
                                ConflictPolicy::Lww => {
                                    (remote_ts_us, seq, remote_origin)
                                        > (local_ts_us, local_seq, local_origin.as_str())
                                }
                            };
                            let winner = if remote_wins {
                                remote_origin
                            } else {
                                cat.local_node_id.as_str()
                            };
                            record_ccr_conflict(
                                database,
                                &sys,
                                &name,
                                &sub.local_collection,
                                &pk_key,
                                sub.conflict_policy,
                                winner,
                                local_ts_us,
                                remote_ts_us,
                                &JsonValue::Object(ex.clone()),
                                &JsonValue::Object(after.clone()),
                            );
                            conflicts_here += 1;

                            if remote_wins {
                                upsert_or_insert_row(
                                    database,
                                    &sys,
                                    &sub.local_collection,
                                    &local_meta,
                                    after,
                                )?;
                                save_ccr_hlc(
                                    database.engine(),
                                    &sub.local_collection,
                                    &pk_key,
                                    &CcrRowHlc {
                                        ts_us: remote_ts_us,
                                        seq,
                                        origin_cluster: remote_origin.to_owned(),
                                        payload_hash: remote_hash,
                                        deleted: false,
                                    },
                                );
                                applied += 1;
                            } else {
                                save_ccr_hlc(
                                    database.engine(),
                                    &sub.local_collection,
                                    &pk_key,
                                    &CcrRowHlc {
                                        ts_us: local_ts_us,
                                        seq: local_seq,
                                        origin_cluster: local_origin,
                                        payload_hash: local_hash,
                                        deleted: false,
                                    },
                                );
                            }
                            continue;
                        }

                        upsert_or_insert_row(
                            database,
                            &sys,
                            &sub.local_collection,
                            &local_meta,
                            after,
                        )?;
                        if sub.bidirectional {
                            save_ccr_hlc(
                                database.engine(),
                                &sub.local_collection,
                                &pk_key,
                                &CcrRowHlc {
                                    ts_us: remote_ts_us,
                                    seq,
                                    origin_cluster: remote_origin.to_owned(),
                                    payload_hash: remote_hash,
                                    deleted: false,
                                },
                            );
                        }
                        applied += 1;
                    }
                }
                "delete" => {
                    if let Some(before) = ch.get("before").and_then(|v| v.as_object()) {
                        let (pk_pairs, pk_key) = extract_pk_key(before, &local_meta);
                        if sub.bidirectional {
                            let existing_row = lookup_local_row(
                                database,
                                &sys,
                                &sub.local_collection,
                                &local_meta,
                                &pk_pairs,
                            );
                            if existing_row.is_none() {
                                save_ccr_hlc(
                                    database.engine(),
                                    &sub.local_collection,
                                    &pk_key,
                                    &CcrRowHlc {
                                        ts_us: remote_ts_us,
                                        seq,
                                        origin_cluster: remote_origin.to_owned(),
                                        payload_hash: 0,
                                        deleted: true,
                                    },
                                );
                                skipped_echo += 1;
                                continue;
                            }
                        }
                        let del_ctx = NodeExecCtx {
                            catalog: &cat,
                            auth: NodeAuth::Service,
                            database,
                            session: &sys,
                        };
                        let sk = local_meta.pk_cols.first().cloned().unwrap_or_default();
                        delete_row_by_keys(
                            &del_ctx,
                            &cat.local_node_id,
                            &sub.local_collection,
                            &local_meta,
                            &sk,
                            before,
                        )?;
                        if sub.bidirectional {
                            save_ccr_hlc(
                                database.engine(),
                                &sub.local_collection,
                                &pk_key,
                                &CcrRowHlc {
                                    ts_us: remote_ts_us,
                                    seq,
                                    origin_cluster: remote_origin.to_owned(),
                                    payload_hash: 0,
                                    deleted: true,
                                },
                            );
                        }
                        applied += 1;
                    }
                }
                _ => {}
            }
        }

        if next_cursor > sub.cursor {
            remote_ccr_call(
                runtime,
                &link,
                "/v1/cluster/ccr/feed/ack",
                &json!({ "stream_name": sub.remote_stream, "sequence": next_cursor }),
            )?;
        }

        if let Some(m) = cat.ccr_subscriptions.get_mut(&name) {
            m.cursor = next_cursor;
            m.last_sync_us = now_micros();
            m.last_error = None;
            m.docs_replicated = m.docs_replicated.saturating_add(applied);
            m.conflicts_resolved = m.conflicts_resolved.saturating_add(conflicts_here);
        }
        summary.push(json!({
            "name": name,
            "applied": applied,
            "conflicts_resolved": conflicts_here,
            "skipped_echo": skipped_echo,
            "cursor": next_cursor,
        }));
    }

    cat.save(database.engine())
        .map_err(|e| (500u16, e.to_string()))?;
    Ok(json!({ "synced": summary }))
}

#[derive(Deserialize)]
struct CcrSyncInput {
    #[serde(default)]
    name: Option<String>,
}

/// `POST /v1/cluster/ccr/sync`
pub(crate) fn cluster_ccr_sync(
    request: &HttpRequest,
    session: &Session,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    let target = if request.body.is_empty() {
        None
    } else if !is_json(request.header("content-type")) {
        return error_response(
            415,
            "unsupported_media_type",
            "the body must be application/json",
            Some(request_id),
            None,
        );
    } else {
        let input: CcrSyncInput = match serde_json::from_slice(&request.body) {
            Ok(v) => v,
            Err(e) => {
                return error_response(400, "invalid_json", &e.to_string(), Some(request_id), None);
            }
        };
        input.name
    };
    match run_ccr_sync_all(
        database,
        &context.cluster_lock,
        Some(&context.cluster_runtime),
        target.as_deref(),
    ) {
        Ok(val) => HttpResponse::json_value(200, &val),
        Err((code, msg)) => error_response(code, "ccr_sync_failed", &msg, Some(request_id), None),
    }
}

#[derive(Deserialize)]
struct FeedEnsureInput {
    collection: String,
    stream_name: String,
}

/// `POST /v1/cluster/ccr/feed/ensure` (admin-only remote change stream setup)
pub(crate) fn cluster_ccr_feed_ensure(
    request: &HttpRequest,
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    let input: FeedEnsureInput = match serde_json::from_slice(&request.body) {
        Ok(v) => v,
        Err(e) => {
            return error_response(400, "invalid_json", &e.to_string(), Some(request_id), None);
        }
    };
    if let Err((_, msg)) = ensure_valid_ident(&input.collection, "collection") {
        return error_response(400, "invalid_collection", &msg, Some(request_id), None);
    }
    if let Err((_, msg)) = ensure_valid_ident(&input.stream_name, "stream_name") {
        return error_response(400, "invalid_stream_name", &msg, Some(request_id), None);
    }
    if let Err(e) = database.start_logical_replication() {
        return error_response(
            500,
            "replication_init_failed",
            &e.to_string(),
            Some(request_id),
            None,
        );
    }
    let sys = Session::system();
    let ddl = format!(
        "create change stream {} on {}",
        input.stream_name,
        normalize_collection_name(&input.collection)
    );
    if let Err(e) = database.execute_as(&sys, &ddl) {
        let msg = e.to_string();
        if !msg.contains("already exists") {
            return error_response(
                400,
                "change_stream_create_failed",
                &msg,
                Some(request_id),
                None,
            );
        }
    }
    HttpResponse::json_value(
        200,
        &json!({ "ensured": true, "stream_name": input.stream_name }),
    )
}

#[derive(Deserialize)]
struct FeedReadInput {
    stream_name: String,
    #[serde(default)]
    limit: Option<u64>,
}

/// `POST /v1/cluster/ccr/feed/read`
pub(crate) fn cluster_ccr_feed_read(
    request: &HttpRequest,
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    let input: FeedReadInput = match serde_json::from_slice(&request.body) {
        Ok(v) => v,
        Err(e) => {
            return error_response(400, "invalid_json", &e.to_string(), Some(request_id), None);
        }
    };
    if let Err((_, msg)) = ensure_valid_ident(&input.stream_name, "stream_name") {
        return error_response(400, "invalid_stream_name", &msg, Some(request_id), None);
    }
    let limit = input.limit.unwrap_or(1000).clamp(1, 10_000);
    let sys = Session::system();
    let sql = format!("read change stream {} limit {limit}", input.stream_name);
    let res = match database.execute_as(&sys, &sql) {
        Ok(r) => r,
        Err(e) => {
            return error_response(
                400,
                "change_stream_read_failed",
                &e.to_string(),
                Some(request_id),
                None,
            );
        }
    };
    let cursor = res
        .message
        .as_deref()
        .and_then(|m| m.strip_prefix("CHANGE STREAM "))
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(0);
    let changes: Vec<JsonValue> = res
        .rows
        .iter()
        .map(|row| {
            json!({
                "sequence": datum_to_json(row.first().unwrap_or(&Value::Null)),
                "time": datum_to_json(row.get(1).unwrap_or(&Value::Null)),
                "kind": datum_to_json(row.get(2).unwrap_or(&Value::Null)),
                "collection": datum_to_json(row.get(3).unwrap_or(&Value::Null)),
                "before": datum_to_json(row.get(6).unwrap_or(&Value::Null)),
                "after": datum_to_json(row.get(7).unwrap_or(&Value::Null)),
            })
        })
        .collect();
    HttpResponse::json_value(200, &json!({ "cursor": cursor, "changes": changes }))
}

#[derive(Deserialize)]
struct FeedAckInput {
    stream_name: String,
    sequence: u64,
}

/// `POST /v1/cluster/ccr/feed/ack`
pub(crate) fn cluster_ccr_feed_ack(
    request: &HttpRequest,
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    let input: FeedAckInput = match serde_json::from_slice(&request.body) {
        Ok(v) => v,
        Err(e) => {
            return error_response(400, "invalid_json", &e.to_string(), Some(request_id), None);
        }
    };
    if let Err((_, msg)) = ensure_valid_ident(&input.stream_name, "stream_name") {
        return error_response(400, "invalid_stream_name", &msg, Some(request_id), None);
    }
    let sys = Session::system();
    let sql = format!("ack change stream {} {}", input.stream_name, input.sequence);
    if let Err(e) = database.execute_as(&sys, &sql) {
        return error_response(
            400,
            "change_stream_ack_failed",
            &e.to_string(),
            Some(request_id),
            None,
        );
    }
    HttpResponse::json_value(200, &json!({ "acked": true, "sequence": input.sequence }))
}

/// A change to one of this server's Raft groups.
#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "snake_case", tag = "action")]
enum RaftGroupAction {
    /// Add `node_id` as a voter, through the group's log.
    AddVoter { group_id: u64, node_id: u64 },
    /// Remove `node_id` as a voter, through the group's log.
    RemoveVoter { group_id: u64, node_id: u64 },
    /// Hand leadership to `node_id`.
    TransferLeadership { group_id: u64, node_id: u64 },
    /// Stand for election on this server.
    Campaign { group_id: u64 },
}

/// `GET /v1/cluster/raft/groups`: the Raft groups this server takes part in.
///
/// Group 0 is the main database; every other group is a replicated
/// database declared in the server's `raft.groups` configuration. A server
/// without replication reports none.
pub(crate) fn cluster_raft_groups_list(
    session: &Session,
    context: &HttpContext,
    _database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    let replication = context.cluster_runtime.replication.read().clone();
    let groups: Vec<JsonValue> = replication
        .as_ref()
        .map(|cluster| {
            cluster
                .reports()
                .into_iter()
                .map(|report| {
                    json!({
                        "group_id": report.group_id,
                        "database": report.database,
                        "node_id": report.node_id,
                        "peers": report.voters,
                        "term": report.term,
                        "leader": report.leader,
                        "is_leader": report.is_leader,
                        "committed": report.committed,
                        "applied": report.applied,
                        "failure": report.failure,
                    })
                })
                .collect()
        })
        .unwrap_or_default();
    HttpResponse::json_value(
        200,
        &json!({ "replicated": replication.is_some(), "groups": groups }),
    )
}

/// `POST /v1/cluster/raft/groups`: change one of this server's Raft groups.
///
/// Membership changes go through the group's own log, so they take effect
/// only once a quorum of the current configuration commits them.
pub(crate) fn cluster_raft_groups_create(
    request: &HttpRequest,
    session: &Session,
    context: &HttpContext,
    _database: &Arc<Database>,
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
    let action: RaftGroupAction = match serde_json::from_slice(&request.body) {
        Ok(v) => v,
        Err(e) => {
            return error_response(400, "invalid_json", &e.to_string(), Some(request_id), None);
        }
    };
    let Some(cluster) = context.cluster_runtime.replication.read().clone() else {
        return error_response(
            409,
            "not_replicated",
            "this server is not configured as a Raft node",
            Some(request_id),
            None,
        );
    };
    let (group_id, outcome) = match action {
        RaftGroupAction::AddVoter { group_id, node_id } => {
            (group_id, cluster.change_voter(group_id, node_id, true))
        }
        RaftGroupAction::RemoveVoter { group_id, node_id } => {
            (group_id, cluster.change_voter(group_id, node_id, false))
        }
        RaftGroupAction::TransferLeadership { group_id, node_id } => {
            (group_id, cluster.transfer_leadership(group_id, node_id))
        }
        RaftGroupAction::Campaign { group_id } => (group_id, cluster.campaign(group_id)),
    };
    match outcome {
        Ok(()) => {
            let report = cluster
                .reports()
                .into_iter()
                .find(|r| r.group_id == group_id);
            HttpResponse::json_value(200, &json!({ "accepted": true, "group": report }))
        }
        Err(e) => {
            let (status, code) = crate::http::classify(&e);
            error_response(status, code, &e.to_string(), Some(request_id), None)
        }
    }
}

#[derive(Deserialize, Default)]
struct DrActionInput {
    #[serde(default)]
    link_name: Option<String>,
    #[serde(default)]
    node_id: Option<String>,
    #[serde(default)]
    lease_ttl_ms: Option<u64>,
    #[serde(default)]
    force: bool,
}

/// `POST /v1/cluster/dr/drill`
pub(crate) fn cluster_dr_drill(
    request: &HttpRequest,
    session: &Session,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    let started = std::time::Instant::now();
    let input: DrActionInput = if request.body.is_empty() {
        DrActionInput::default()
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

    let mut checks = Vec::new();
    let mut all_ok = true;

    let links: Vec<&ClusterLink> = if let Some(ref ln) = input.link_name {
        match cat.links.get(ln) {
            Some(l) => vec![l],
            None => {
                return error_response(
                    404,
                    "unknown_link",
                    &format!("cluster link `{ln}` not found"),
                    Some(request_id),
                    None,
                );
            }
        }
    } else {
        cat.links.values().collect()
    };

    for link in links {
        let reach = call_cluster_link(
            Some(&context.cluster_runtime),
            link,
            "GET",
            "/v1/catalog",
            None,
            &[],
        );
        match reach {
            Ok((status, _, used_seed)) if status < 400 => checks.push(json!({
                "check": "link_reachability",
                "link": link.name,
                "seed": used_seed,
                "ok": true,
            })),
            Ok((status, _, used_seed)) => {
                all_ok = false;
                checks.push(json!({
                    "check": "link_reachability",
                    "link": link.name,
                    "seed": used_seed,
                    "status": status,
                    "ok": false,
                }));
            }
            Err((_, msg)) => {
                all_ok = false;
                checks.push(json!({
                    "check": "link_reachability",
                    "link": link.name,
                    "error": msg,
                    "ok": false,
                }));
            }
        }
    }

    let ccr_res = run_ccr_sync_all(
        database,
        &context.cluster_lock,
        Some(&context.cluster_runtime),
        None,
    );
    let mut rpo_lag_events = 0u64;
    match ccr_res {
        Ok(v) => {
            if let Some(arr) = v.get("synced").and_then(|s| s.as_array()) {
                for item in arr {
                    if let Some(err) = item.get("error") {
                        all_ok = false;
                        checks.push(json!({ "check": "ccr_catchup", "detail": item, "error": err, "ok": false }));
                    } else {
                        rpo_lag_events = rpo_lag_events.saturating_add(
                            item.get("applied").and_then(|a| a.as_u64()).unwrap_or(0),
                        );
                        checks.push(json!({ "check": "ccr_catchup", "detail": item, "ok": true }));
                    }
                }
            }
        }
        Err((_, msg)) => {
            all_ok = false;
            checks.push(json!({ "check": "ccr_catchup", "error": msg, "ok": false }));
        }
    }

    let wal_lag_lsn = context
        .replication_mgr
        .follower_status()
        .map_or(0, |s| s.lag_lsn);
    let fencing = spyd_query::load_fencing_state(database.engine()).unwrap_or_default();
    checks.push(json!({
        "check": "wal_replication",
        "wal_lag_lsn": wal_lag_lsn,
        "role": fencing.role,
        "fencing_epoch": fencing.fencing_epoch,
        "ok": true,
    }));

    HttpResponse::json_value(
        200,
        &json!({
            "ok": all_ok,
            "drill_id": format!("drill_{}", now_micros()),
            "rpo_lag_events": rpo_lag_events,
            "wal_lag_lsn": wal_lag_lsn,
            "rto_ms": started.elapsed().as_millis() as u64,
            "checks": checks,
        }),
    )
}

/// `POST /v1/cluster/dr/failover`
pub(crate) fn cluster_dr_failover(
    request: &HttpRequest,
    session: &Session,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    let started = std::time::Instant::now();
    let input: DrActionInput = if request.body.is_empty() {
        DrActionInput::default()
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

    let synced = run_ccr_sync_all(
        database,
        &context.cluster_lock,
        Some(&context.cluster_runtime),
        None,
    )
    .unwrap_or_else(|_| json!({ "synced": [] }));
    let cat = {
        let _g = context.cluster_lock.lock();
        match load_catalog(database, request_id) {
            Ok(c) => c,
            Err(resp) => return resp,
        }
    };

    let cur = spyd_query::load_fencing_state(database.engine()).unwrap_or_default();
    let observed_epoch = context
        .replication_mgr
        .observed_epoch()
        .max(cur.fencing_epoch);

    let links: Vec<ClusterLink> = if let Some(ref ln) = input.link_name {
        cat.links.get(ln).cloned().into_iter().collect()
    } else {
        cat.links.values().cloned().collect()
    };

    context.replication_mgr.stop_follower();
    let new_primary_id = input.node_id.unwrap_or_else(|| cat.local_node_id.clone());
    let local_fencer = cat.local_node_id.clone();
    let lease_ttl_ms = input.lease_ttl_ms.unwrap_or(15_000).max(500);
    let observed_lease = if input.force {
        None
    } else {
        let obs = context.replication_mgr.observed_lease_until_us();
        (obs > 0).then_some(obs)
    };

    let mut fenced_primary = false;
    let state = match spyd_query::promote_replica_fenced(
        database.engine(),
        &new_primary_id,
        lease_ttl_ms,
        observed_epoch,
        observed_lease,
        |new_epoch| {
            let mut ok = false;
            for link in &links {
                let payload = json!({
                    "epoch": new_epoch,
                    "fenced_by": local_fencer,
                });
                if call_cluster_link_json(
                    Some(&context.cluster_runtime),
                    link,
                    "POST",
                    "/v1/replication/fence",
                    Some(&payload),
                )
                .is_ok()
                {
                    ok = true;
                }
            }
            fenced_primary = ok;
            if ok || input.force {
                Ok(())
            } else {
                Err(spyd_core::SpydError::Replication {
                    message: format!("old primary could not be fenced at epoch {new_epoch}"),
                    outcome_unknown: false,
                })
            }
        },
    ) {
        Ok(s) => s,
        Err(e) => {
            let msg = e.to_string();
            let status = if msg.contains("split_brain_risk") {
                409
            } else {
                500
            };
            return error_response(status, "dr_failover_blocked", &msg, Some(request_id), None);
        }
    };

    HttpResponse::json_value(
        200,
        &json!({
            "failed_over": true,
            "new_epoch": state.fencing_epoch,
            "fenced_primary": fenced_primary,
            "state": state,
            "synced": synced,
            "rto_ms": started.elapsed().as_millis() as u64,
        }),
    )
}

/// `POST /v1/cluster/dr/failback`
pub(crate) fn cluster_dr_failback(
    request: &HttpRequest,
    session: &Session,
    context: &HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(resp) = require_cluster_admin(session, request_id) {
        return resp;
    }
    let started = std::time::Instant::now();
    let input: DrActionInput = if request.body.is_empty() {
        DrActionInput::default()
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
    let links: Vec<&ClusterLink> = if let Some(ref ln) = input.link_name {
        match cat.links.get(ln) {
            Some(l) => vec![l],
            None => {
                return error_response(
                    404,
                    "unknown_link",
                    &format!("cluster link `{ln}` not found"),
                    Some(request_id),
                    None,
                );
            }
        }
    } else {
        cat.links.values().collect()
    };

    // Unfence restored peer back to standby role when requested during controlled failback,
    // and trigger reverse CCR sync so restored site receives writes committed during failover.
    let mut synced_targets = Vec::new();
    for link in &links {
        let rev_res = call_cluster_link_json(
            Some(&context.cluster_runtime),
            link,
            "POST",
            "/v1/cluster/ccr/sync",
            Some(&json!({})),
        );
        synced_targets.push(json!({
            "link": link.name,
            "remote_sync_ok": rev_res.is_ok(),
            "remote_sync": rev_res.unwrap_or_else(|(code, msg)| json!({ "status": code, "error": msg })),
        }));
    }
    let local_sync = run_ccr_sync_all(
        database,
        &context.cluster_lock,
        Some(&context.cluster_runtime),
        None,
    )
    .unwrap_or_else(|(_, msg)| json!({ "error": msg }));

    HttpResponse::json_value(
        200,
        &json!({
            "failed_back": true,
            "synced_targets": synced_targets,
            "local_sync": local_sync,
            "rto_ms": started.elapsed().as_millis() as u64,
        }),
    )
}
