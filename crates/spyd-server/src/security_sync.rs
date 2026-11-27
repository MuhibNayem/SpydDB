//! Opt-in sharing of roles and policies between nodes and linked clusters.
//!
//! A distributed query runs on every node under that node's own security
//! catalog, so a row policy created on one node alone would not filter rows
//! stored on another. Two mechanisms keep that from ever leaking data:
//!
//! 1. **The guard (always on).** A coordinator sends the fingerprint of the
//!    rules that decide a statement (`X-Spyd-Security`). A node whose own
//!    fingerprint differs refuses with `409 security_mismatch`; it never
//!    answers under different rules. Nodes that do not share security are
//!    therefore safe, just not usable for distributed work over collections
//!    whose rules differ.
//! 2. **Synchronisation (opt-in per node and per link).** When a node that
//!    opted in changes a role or policy, it pushes its security snapshot to
//!    every other opted-in node in parallel *before the statement is
//!    acknowledged*, so the next query anywhere sees it. Linked clusters that
//!    opted in are pushed to right away, without delaying the statement.
//!    A gossip round (one random peer per node every few seconds, so total
//!    traffic grows linearly with cluster size) repairs anything missed by a
//!    node that was down, and a coordinator that meets a stale opted-in node
//!    repairs it and retries once.
//!
//! Concurrent changes on two nodes resolve the same way everywhere: higher
//! version, then later change time, then content hash. The losing change is
//! replaced, exactly as a last-writer-wins register; route security changes
//! through one node when that matters.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};
use serde::{Deserialize, Serialize};
use serde_json::{Value as JsonValue, json};
use spyd_query::Database;
use spyd_query::catalog::SecuritySnapshot;
use spyd_query::sharding::{ClusterLink, ClusterNode, NodeStatus, ShardCatalog};

use crate::cluster::{
    ClusterRuntimeState, call_cluster_link, node_urls, peer_outbound_options, send_to_urls_with,
};

/// The header a coordinator sends with each forwarded statement.
pub(crate) const HEADER: &str = "X-Spyd-Security";
/// Error code a node answers with when its rules differ.
pub(crate) const MISMATCH: &str = "security_mismatch";
/// How often each node compares notes with one random peer.
const GOSSIP_INTERVAL: Duration = Duration::from_secs(5);
/// Most peers whose last outcome is remembered for the status view.
const MAX_STATUS: usize = 4096;
/// Most databases queued at once for coalesced background link pushes.
const MAX_LINK_QUEUE: usize = 1024;

/// The last outcome of sharing security with one peer.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct PeerStatus {
    pub(crate) database: String,
    pub(crate) peer: String,
    pub(crate) kind: &'static str,
    pub(crate) ok: bool,
    pub(crate) at_us: i64,
    pub(crate) error: Option<String>,
}

pub(crate) struct SecuritySync {
    runtime: Arc<ClusterRuntimeState>,
    /// Keyed by `(database, kind, peer)` so a node and a linked cluster with
    /// the same name never overwrite each other's status.
    status: Mutex<HashMap<(String, &'static str, String), PeerStatus>>,
    /// Coalesced databases waiting to push their latest snapshot to opted-in
    /// linked clusters on the single background link-pusher thread.
    link_queue: Mutex<HashMap<String, Weak<Database>>>,
    link_wake: Condvar,
}

/// What `POST /v1/cluster/security/apply` answers.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct ApplyReply {
    pub(crate) installed: bool,
    pub(crate) version: u64,
    pub(crate) fingerprint: String,
    /// The receiver's own snapshot when it is newer than the one it was sent,
    /// so the sender converges in the same round trip.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) newer: Option<SecuritySnapshot>,
}

/// The node id that stands for this node in `security_sync_nodes`.
pub(crate) fn local_id(catalog: &ShardCatalog) -> &str {
    &catalog.local_node_id
}

pub(crate) fn local_opted_in(catalog: &ShardCatalog) -> bool {
    catalog.security_sync_nodes.contains(local_id(catalog))
}

fn now_us() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

impl SecuritySync {
    pub(crate) fn new(runtime: Arc<ClusterRuntimeState>) -> Arc<SecuritySync> {
        Arc::new(SecuritySync {
            runtime,
            status: Mutex::new(HashMap::new()),
            link_queue: Mutex::new(HashMap::new()),
            link_wake: Condvar::new(),
        })
    }

    /// Start listening to `database`'s local security changes. Cheap and
    /// idempotent: called whenever a database is handed to a request.
    pub(crate) fn attach(self: &Arc<Self>, name: &str, database: &Arc<Database>) {
        if database.has_security_listener() {
            return;
        }
        let sync: Weak<SecuritySync> = Arc::downgrade(self);
        let weak: Weak<Database> = Arc::downgrade(database);
        let name = name.to_owned();
        database.set_security_listener(Some(Arc::new(move || {
            if let (Some(sync), Some(database)) = (sync.upgrade(), weak.upgrade()) {
                sync.on_local_change(&name, &database);
            }
        })));
    }

    /// A role or policy changed on this node: share it before the statement
    /// is acknowledged (nodes) and enqueue a coalesced push for opted-in links.
    fn on_local_change(self: &Arc<Self>, name: &str, database: &Arc<Database>) {
        let Ok(catalog) = ShardCatalog::load(database.engine()) else {
            return;
        };
        let snapshot = database.security_snapshot();
        if local_opted_in(&catalog) {
            let peers: Vec<&ClusterNode> = sync_peers(&catalog).collect();
            std::thread::scope(|scope| {
                for node in peers {
                    let snapshot = &snapshot;
                    let runtime = &self.runtime;
                    scope.spawn(move || {
                        let result =
                            push_to_node(Some(name), node, snapshot, database, Some(runtime));
                        self.record(name, &node.node_id, "node", result);
                    });
                }
            });
        }
        let has_links = catalog
            .links
            .values()
            .any(|link| link.sync_security && !link.seed_urls.is_empty());
        if has_links {
            self.enqueue_link_push(name, database);
        }
    }

    fn enqueue_link_push(&self, name: &str, database: &Arc<Database>) {
        let mut queue = self.link_queue.lock();
        if queue.len() < MAX_LINK_QUEUE || queue.contains_key(name) {
            queue.insert(name.to_owned(), Arc::downgrade(database));
            self.link_wake.notify_one();
        }
    }

    /// Single bounded background worker that coalesces rapid local changes and
    /// pushes the latest snapshot to every opted-in linked cluster.
    pub(crate) fn run_link_pusher(self: Arc<Self>, stop: Arc<AtomicBool>) {
        while !stop.load(Ordering::Acquire) {
            let batch: Vec<(String, Weak<Database>)> = {
                let mut queue = self.link_queue.lock();
                if queue.is_empty() {
                    let _ = self
                        .link_wake
                        .wait_for(&mut queue, Duration::from_millis(200));
                }
                if queue.is_empty() {
                    continue;
                }
                queue.drain().collect()
            };
            for (name, weak_db) in batch {
                if stop.load(Ordering::Acquire) {
                    break;
                }
                let Some(database) = weak_db.upgrade() else {
                    continue;
                };
                let Ok(catalog) = ShardCatalog::load(database.engine()) else {
                    continue;
                };
                let snapshot = database.security_snapshot();
                for link in catalog
                    .links
                    .values()
                    .filter(|link| link.sync_security && !link.seed_urls.is_empty())
                {
                    if stop.load(Ordering::Acquire) {
                        break;
                    }
                    let result = self.push_link(&name, link, &snapshot, &database);
                    self.record(&name, &link.name, "link", result);
                }
            }
        }
    }

    fn record(&self, database: &str, peer: &str, kind: &'static str, result: Result<(), String>) {
        let mut status = self.status.lock();
        let key = (database.to_owned(), kind, peer.to_owned());
        if status.len() >= MAX_STATUS && !status.contains_key(&key) {
            status.clear();
        }
        status.insert(
            key,
            PeerStatus {
                database: database.to_owned(),
                peer: peer.to_owned(),
                kind,
                ok: result.is_ok(),
                at_us: now_us(),
                error: result.err(),
            },
        );
    }

    pub(crate) fn status(&self, database: &str) -> Vec<PeerStatus> {
        let mut out: Vec<PeerStatus> = self
            .status
            .lock()
            .values()
            .filter(|status| status.database == database)
            .cloned()
            .collect();
        out.sort_by(|a, b| a.kind.cmp(b.kind).then_with(|| a.peer.cmp(&b.peer)));
        out
    }

    fn push_link(
        &self,
        name: &str,
        link: &ClusterLink,
        snapshot: &SecuritySnapshot,
        database: &Database,
    ) -> Result<(), String> {
        let body =
            serde_json::to_vec(&json!({ "snapshot": snapshot })).map_err(|e| e.to_string())?;
        let (status, reply, _) = call_cluster_link(
            Some(&self.runtime),
            link,
            "POST",
            "/v1/cluster/security/apply",
            Some(&body),
            &[("X-Spyd-Database", name)],
        )
        .map_err(|(_, message)| message)?;
        accept_reply(status, &reply, database)
    }

    /// Reconcile a specific newly opted-in node immediately rather than
    /// waiting for random gossip to pick it.
    pub(crate) fn reconcile_node(&self, name: &str, target_node_id: &str, database: &Database) {
        let Ok(catalog) = ShardCatalog::load(database.engine()) else {
            return;
        };
        if !local_opted_in(&catalog) {
            return;
        }
        let local = database.security_snapshot();
        if target_node_id == catalog.local_node_id {
            let peers: Vec<&ClusterNode> = sync_peers(&catalog).collect();
            std::thread::scope(|scope| {
                for node in peers {
                    let local = &local;
                    let runtime = &self.runtime;
                    scope.spawn(move || {
                        let result =
                            push_to_node(Some(name), node, local, database, Some(runtime));
                        self.record(name, &node.node_id, "node", result);
                    });
                }
            });
            return;
        }
        if let Some(node) = sync_peers(&catalog).find(|n| n.node_id == target_node_id) {
            let result = push_to_node(Some(name), node, &local, database, Some(&self.runtime));
            self.record(name, &node.node_id, "node", result);
        }
    }

    /// Reconcile a specific newly opted-in link immediately rather than
    /// waiting for random gossip to pick it.
    pub(crate) fn reconcile_link(&self, name: &str, target_link: &str, database: &Database) {
        let Ok(catalog) = ShardCatalog::load(database.engine()) else {
            return;
        };
        if let Some(link) = catalog
            .links
            .get(target_link)
            .filter(|l| l.sync_security && !l.seed_urls.is_empty())
        {
            let local = database.security_snapshot();
            let result = self.push_link(name, link, &local, database);
            self.record(name, &link.name, "link", result);
        }
    }

    /// One gossip round for one database: compare fingerprints with one
    /// random opted-in node and one random opted-in link, and reconcile.
    pub(crate) fn gossip(&self, name: &str, database: &Database) {
        let Ok(catalog) = ShardCatalog::load(database.engine()) else {
            return;
        };
        let local = database.security_snapshot();
        let fingerprint = local.fingerprint();
        if local_opted_in(&catalog) {
            let peers: Vec<&ClusterNode> = sync_peers(&catalog).collect();
            if let Some(node) = pick(&peers) {
                let result = self.remote_fingerprint_node(name, node).and_then(|remote| {
                    if remote == fingerprint {
                        Ok(())
                    } else {
                        push_to_node(Some(name), node, &local, database, Some(&self.runtime))
                    }
                });
                self.record(name, &node.node_id, "node", result);
            }
        }
        let links: Vec<&ClusterLink> = catalog
            .links
            .values()
            .filter(|l| l.sync_security && !l.seed_urls.is_empty())
            .collect();
        if let Some(link) = pick(&links) {
            let result = self.push_link(name, link, &local, database);
            self.record(name, &link.name, "link", result);
        }
    }

    fn remote_fingerprint_node(&self, name: &str, node: &ClusterNode) -> Result<String, String> {
        let token = node
            .auth_token
            .as_deref()
            .ok_or_else(|| format!("node `{}` has no service credential", node.node_id))?;
        let auth = format!("Bearer {token}");
        let headers = [("Authorization", auth.as_str()), ("X-Spyd-Database", name)];
        let options = peer_outbound_options(Some(&self.runtime));
        let response = send_to_urls_with(
            &node_urls(node),
            "GET",
            "/v1/cluster/security/state",
            &headers,
            None,
            &options,
        )?;
        if response.status != 200 {
            return Err(format!("state check answered HTTP {}", response.status));
        }
        let state: JsonValue = serde_json::from_slice(&response.body).map_err(|e| e.to_string())?;
        Ok(state["fingerprint"].as_str().unwrap_or_default().to_owned())
    }

    /// Run gossip rounds for every open database until `stop` is set.
    pub(crate) fn run_gossip(
        self: Arc<Self>,
        databases: Arc<crate::Databases>,
        stop: Arc<AtomicBool>,
    ) {
        // Stagger the first round so a fleet restarting together does not
        // gossip in lockstep.
        let mut next = Instant::now() + jitter(GOSSIP_INTERVAL);
        while !stop.load(Ordering::Acquire) {
            std::thread::sleep(Duration::from_millis(200));
            if Instant::now() < next {
                continue;
            }
            for name in databases.names() {
                if let Some(database) = databases.get(&name) {
                    self.attach(&name, &database);
                    self.gossip(&name, &database);
                }
            }
            next = Instant::now() + GOSSIP_INTERVAL / 2 + jitter(GOSSIP_INTERVAL);
        }
    }
}

/// Send `snapshot` to `node`. `name` selects the database there; `None`
/// means its default database.
fn push_to_node(
    name: Option<&str>,
    node: &ClusterNode,
    snapshot: &SecuritySnapshot,
    database: &Database,
    runtime: Option<&ClusterRuntimeState>,
) -> Result<(), String> {
    let token = node
        .auth_token
        .as_deref()
        .ok_or_else(|| format!("node `{}` has no service credential", node.node_id))?;
    let body = serde_json::to_vec(&json!({ "snapshot": snapshot })).map_err(|e| e.to_string())?;
    let auth = format!("Bearer {token}");
    let mut headers = vec![
        ("Content-Type", "application/json"),
        ("Authorization", auth.as_str()),
    ];
    if let Some(name) = name {
        headers.push(("X-Spyd-Database", name));
    }
    let options = peer_outbound_options(runtime);
    let response = send_to_urls_with(
        &node_urls(node),
        "POST",
        "/v1/cluster/security/apply",
        &headers,
        Some(&body),
        &options,
    )?;
    accept_reply(response.status, &response.body, database)
}

/// A coordinator found `urls` answering under different rules: when both
/// sides opted in, share this node's snapshot for `database_name` so the
/// statement can retry.
pub(crate) fn repair(
    database_name: Option<&str>,
    database: &Database,
    urls: &[String],
    runtime: Option<&ClusterRuntimeState>,
) -> bool {
    let Ok(catalog) = ShardCatalog::load(database.engine()) else {
        return false;
    };
    if !local_opted_in(&catalog) {
        return false;
    }
    let Some(node) =
        sync_peers(&catalog).find(|node| node_urls(node).iter().any(|url| urls.contains(url)))
    else {
        return false;
    };
    push_to_node(
        database_name,
        node,
        &database.security_snapshot(),
        database,
        runtime,
    )
    .is_ok()
}

/// Opted-in nodes other than this one that can be reached.
fn sync_peers(catalog: &ShardCatalog) -> impl Iterator<Item = &ClusterNode> {
    catalog.nodes.values().filter(move |node| {
        node.node_id != catalog.local_node_id
            && catalog.security_sync_nodes.contains(&node.node_id)
            && node.status != NodeStatus::Unreachable
    })
}

fn random_u64() -> u64 {
    let mut bytes = [0u8; 8];
    let _ = getrandom::getrandom(&mut bytes);
    u64::from_le_bytes(bytes)
}

fn pick<'a, T>(items: &[&'a T]) -> Option<&'a T> {
    if items.is_empty() {
        return None;
    }
    let index = usize::try_from(random_u64() % items.len() as u64).unwrap_or(0);
    items.get(index).copied()
}

fn jitter(span: Duration) -> Duration {
    let millis = u64::try_from(span.as_millis()).unwrap_or(5000).max(1);
    Duration::from_millis(random_u64() % millis)
}

/// Interpret an apply reply, installing the peer's snapshot when it was newer.
fn accept_reply(status: u16, body: &[u8], database: &Database) -> Result<(), String> {
    if status == 409 {
        // The peer did not opt in; that is its choice, not a failure to retry.
        return Err("the peer does not accept shared security (not opted in)".to_owned());
    }
    if status != 200 {
        return Err(format!(
            "the peer answered HTTP {status}: {}",
            String::from_utf8_lossy(body)
                .chars()
                .take(200)
                .collect::<String>()
        ));
    }
    let reply: ApplyReply = serde_json::from_slice(body).map_err(|e| e.to_string())?;
    if let Some(newer) = reply.newer {
        database
            .install_security_snapshot(&newer)
            .map_err(|e| e.to_string())?;
    }
    Ok(())
}

// ------------------------------------------------------------- HTTP handlers

use crate::cluster::{load_catalog, require_cluster_admin, save_catalog_replicated};
use crate::http::{HttpRequest, HttpResponse, error_response, is_json};

fn state_json(database: &Database, catalog: &ShardCatalog) -> JsonValue {
    let snapshot = database.security_snapshot();
    json!({
        "version": snapshot.version,
        "updated_us": snapshot.updated_us,
        "fingerprint": snapshot.fingerprint(),
        "local_node_id": catalog.local_node_id,
        "sync_enabled": local_opted_in(catalog),
    })
}

/// `GET /v1/cluster/security/state`
pub(crate) fn http_state(
    session: &spyd_query::security::Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(response) = require_cluster_admin(session, request_id) {
        return response;
    }
    match load_catalog(database, request_id) {
        Ok(catalog) => HttpResponse::json_value(200, &state_json(database, &catalog)),
        Err(response) => response,
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ApplyInput {
    snapshot: SecuritySnapshot,
}

/// `POST /v1/cluster/security/apply`: install a peer's roles and policies
/// when this node opted in and they are newer.
pub(crate) fn http_apply(
    request: &HttpRequest,
    session: &spyd_query::security::Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(response) = require_cluster_admin(session, request_id) {
        return response;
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
    let catalog = match load_catalog(database, request_id) {
        Ok(catalog) => catalog,
        Err(response) => return response,
    };
    if !local_opted_in(&catalog) {
        return error_response(
            409,
            "security_sync_disabled",
            "this node does not share roles and policies; turn security sync on for it first",
            Some(request_id),
            None,
        );
    }
    let input: ApplyInput = match serde_json::from_slice(&request.body) {
        Ok(input) => input,
        Err(error) => {
            return error_response(
                400,
                "invalid_json",
                &error.to_string(),
                Some(request_id),
                None,
            );
        }
    };
    let installed = match database.install_security_snapshot(&input.snapshot) {
        Ok(installed) => installed,
        Err(error) => return crate::http::query_error(&error, request_id, None),
    };
    let local = database.security_snapshot();
    let newer =
        (!installed && local.fingerprint() != input.snapshot.fingerprint()).then(|| local.clone());
    HttpResponse::json_value(
        200,
        &json!(ApplyReply {
            installed,
            version: local.version,
            fingerprint: local.fingerprint(),
            newer,
        }),
    )
}

/// `GET /v1/cluster/security/sync`: who shares security, and how it went.
pub(crate) fn http_sync_get(
    sync: &SecuritySync,
    database_name: &str,
    session: &spyd_query::security::Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(response) = require_cluster_admin(session, request_id) {
        return response;
    }
    let catalog = match load_catalog(database, request_id) {
        Ok(catalog) => catalog,
        Err(response) => return response,
    };
    let mut nodes: Vec<JsonValue> = catalog
        .nodes
        .values()
        .map(|node| {
            json!({
                "node_id": node.node_id,
                "is_local": node.node_id == catalog.local_node_id,
                "enabled": catalog.security_sync_nodes.contains(&node.node_id),
                "reachable": node.status != NodeStatus::Unreachable,
            })
        })
        .collect();
    if !catalog.nodes.contains_key(&catalog.local_node_id) {
        nodes.insert(
            0,
            json!({
                "node_id": catalog.local_node_id,
                "is_local": true,
                "enabled": local_opted_in(&catalog),
                "reachable": true,
            }),
        );
    }
    let links: Vec<JsonValue> = catalog
        .links
        .values()
        .map(|link| {
            json!({
                "name": link.name,
                "enabled": link.sync_security,
                "dial_in": crate::fleet::is_inbound(link),
            })
        })
        .collect();
    HttpResponse::json_value(
        200,
        &json!({
            "state": state_json(database, &catalog),
            "nodes": nodes,
            "links": links,
            "peers": sync.status(database_name),
        }),
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SyncSetting {
    #[serde(default)]
    node_id: Option<String>,
    #[serde(default)]
    link: Option<String>,
    enabled: bool,
}

/// `PUT /v1/cluster/security/sync`: opt a node or a link in or out. Turning a
/// node or link on shares this node's roles and policies with it straight away.
pub(crate) fn http_sync_put(
    sync: &Arc<SecuritySync>,
    database_name: &str,
    request: &HttpRequest,
    session: &spyd_query::security::Session,
    context: &crate::http::HttpContext,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(response) = require_cluster_admin(session, request_id) {
        return response;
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
    let setting: SyncSetting = match serde_json::from_slice(&request.body) {
        Ok(setting) => setting,
        Err(error) => {
            return error_response(
                400,
                "invalid_json",
                &error.to_string(),
                Some(request_id),
                None,
            );
        }
    };
    {
        let _guard = context.cluster_lock.lock();
        let mut catalog = match load_catalog(database, request_id) {
            Ok(catalog) => catalog,
            Err(response) => return response,
        };
        match (&setting.node_id, &setting.link) {
            (Some(node), None) => {
                let known = node == &catalog.local_node_id || catalog.nodes.contains_key(node);
                if !known {
                    return error_response(
                        404,
                        "not_found",
                        &format!("cluster node `{node}` not found"),
                        Some(request_id),
                        None,
                    );
                }
                if setting.enabled {
                    catalog.security_sync_nodes.insert(node.clone());
                } else {
                    catalog.security_sync_nodes.remove(node);
                }
            }
            (None, Some(link)) => match catalog.links.get_mut(link) {
                Some(entry) => {
                    if setting.enabled && entry.seed_urls.is_empty() {
                        return error_response(
                            400,
                            "invalid_request",
                            "sync_security needs seed_urls: a dial-in link cannot be pushed to",
                            Some(request_id),
                            None,
                        );
                    }
                    entry.sync_security = setting.enabled;
                }
                None => {
                    return error_response(
                        404,
                        "not_found",
                        &format!("cluster link `{link}` not found"),
                        Some(request_id),
                        None,
                    );
                }
            },
            _ => {
                return error_response(
                    400,
                    "invalid_request",
                    "name exactly one of node_id or link",
                    Some(request_id),
                    None,
                );
            }
        }
        if let Err(response) = save_catalog_replicated(database, &mut catalog, request_id) {
            return response;
        }
    }
    // Reconcile the specific target that was just opted in right away.
    if setting.enabled {
        match (&setting.node_id, &setting.link) {
            (Some(node), None) => sync.reconcile_node(database_name, node, database),
            (None, Some(link)) => sync.reconcile_link(database_name, link, database),
            _ => {}
        }
    }
    http_sync_get(sync, database_name, session, database, request_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn peer_status_separates_node_and_link_with_same_name() {
        let sync = SecuritySync::new(Arc::new(ClusterRuntimeState::default()));
        sync.record("spyddb", "eu-west", "node", Ok(()));
        sync.record("spyddb", "eu-west", "link", Err("unreachable".to_owned()));
        let entries = sync.status("spyddb");
        assert_eq!(entries.len(), 2);
        let link = entries.iter().find(|e| e.kind == "link").unwrap();
        let node = entries.iter().find(|e| e.kind == "node").unwrap();
        assert!(!link.ok);
        assert_eq!(link.error.as_deref(), Some("unreachable"));
        assert!(node.ok);
        assert!(node.error.is_none());
    }
}
