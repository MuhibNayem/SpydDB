//! Live fleet monitoring: one Studio watches every linked cluster.
//!
//! * Every server publishes a compact summary of itself, built from counters
//!   it already keeps in memory (no query, no scan per tick), on
//!   `GET /v1/cluster/telemetry/stream`.
//! * A hub follows that stream on each linked cluster over one long-lived
//!   connection per link. All links share one small async runtime, so a
//!   thousand links cost a thousand sockets, not a thousand threads. Each
//!   link reconnects on its own with exponential backoff and full jitter, and
//!   the first connects are staggered, so a hub restart does not reach every
//!   cluster in the same second.
//! * The hub keeps the latest summary per cluster and publishes changes to
//!   Studio browsers on `GET /v1/cluster/fleet/stream`, coalesced per tick.
//!
//! Connections use each link's trust policy (private CA, certificate pin)
//! and the address policy that blocks metadata and link-local ranges, checked
//! on every resolved address right before connecting.

use std::collections::{BTreeMap, HashMap};
use std::hash::{Hash, Hasher};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use parking_lot::{Mutex, RwLock};
use serde::Serialize;
use serde_json::{Value as JsonValue, json};
use spyd_query::sharding::{ClusterEnvironment, ClusterLink, NodeStatus, ShardCatalog};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

use crate::cluster::{ClusterRuntimeState, link_outbound_options};
use crate::metrics::Metrics;
use crate::stream_hub::{FrameSource, event};

/// How often the local summary is rebuilt.
const TELEMETRY_INTERVAL: Duration = Duration::from_secs(2);
/// How often the topology part of the summary is re-read.
const TOPOLOGY_INTERVAL: Duration = Duration::from_secs(5);
/// How often links are reconciled against the catalog.
const RECONCILE_INTERVAL: Duration = Duration::from_secs(5);
/// A stream with no line for this long is considered dead.
const READ_IDLE: Duration = Duration::from_secs(45);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_BACKOFF: Duration = Duration::from_secs(30);
/// Longest event line accepted from a peer.
const MAX_LINE: usize = 1024 * 1024;
/// Largest total `data:` payload accepted for one SSE event.
const MAX_EVENT_BYTES: usize = 1024 * 1024;
/// Longest SSE `event:` name accepted from a peer.
const MAX_EVENT_NAME: usize = 256;
/// Most HTTP response header lines accepted when opening a peer stream.
const MAX_HEADERS: usize = 64;
/// Most links watched at once.
const MAX_LINKS: usize = 10_000;
/// Removed clusters remembered for deltas.
const MAX_REMOVED: usize = 1024;
/// Most publisher connections read at once.
const MAX_PUBLISHERS: usize = 4096;

fn now_us() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

fn random_u64() -> u64 {
    let mut bytes = [0u8; 8];
    let _ = getrandom::getrandom(&mut bytes);
    u64::from_le_bytes(bytes)
}

// ------------------------------------------------------------ local summary

/// This server's own summary, rebuilt at most every two seconds.
pub(crate) struct LocalTelemetry {
    databases: Arc<crate::Databases>,
    metrics: Arc<Metrics>,
    pool: Arc<spyd_query::pool::StatementPool>,
    draining: Arc<AtomicBool>,
    started: Instant,
    state: Mutex<TelemetryState>,
    revision: AtomicU64,
}

struct TelemetryState {
    built: Option<Instant>,
    json: Vec<u8>,
    topology: Option<(Instant, JsonValue)>,
}

impl LocalTelemetry {
    pub(crate) fn new(
        databases: Arc<crate::Databases>,
        metrics: Arc<Metrics>,
        pool: Arc<spyd_query::pool::StatementPool>,
        draining: Arc<AtomicBool>,
    ) -> Arc<LocalTelemetry> {
        Arc::new(LocalTelemetry {
            databases,
            metrics,
            pool,
            draining,
            started: Instant::now(),
            state: Mutex::new(TelemetryState {
                built: None,
                json: Vec::new(),
                topology: None,
            }),
            revision: AtomicU64::new(0),
        })
    }

    fn topology(&self) -> JsonValue {
        let database = self.databases.default_database();
        let Ok(catalog) = ShardCatalog::load(database.engine()) else {
            return json!({});
        };
        let healthy = catalog
            .nodes
            .values()
            .filter(|node| node.status == NodeStatus::Healthy)
            .count();
        let snapshot = database.security_snapshot();
        json!({
            "node_id": catalog.local_node_id,
            "generation": catalog.generation,
            "coordinator_leader": catalog.coordinator_leader,
            "nodes": catalog.nodes.len().max(1),
            "healthy_nodes": if catalog.nodes.is_empty() { 1 } else { healthy },
            "sharded_collections": catalog.collections.len(),
            "shards": catalog.collections.values().map(|c| c.shards.len()).sum::<usize>(),
            "links": catalog.links.len(),
            "ccr_subscriptions": catalog.ccr_subscriptions.len(),
            "ccr_errors": catalog.ccr_subscriptions.values().filter(|s| s.last_error.is_some()).count(),
            "migrations": catalog.active_migrations.len(),
            "security": {
                "version": snapshot.version,
                "fingerprint": snapshot.fingerprint(),
                "sync_enabled": crate::security_sync::local_opted_in(&catalog),
            },
            "databases": self.databases.names().len(),
        })
    }

    /// The current summary as JSON bytes, rebuilding it when stale.
    pub(crate) fn summary(&self) -> Vec<u8> {
        self.refresh();
        self.state.lock().json.clone()
    }

    fn refresh(&self) {
        let mut state = self.state.lock();
        if state
            .built
            .is_some_and(|at| at.elapsed() < TELEMETRY_INTERVAL)
        {
            return;
        }
        let topology = match &state.topology {
            Some((at, value)) if at.elapsed() < TOPOLOGY_INTERVAL => value.clone(),
            _ => {
                let value = self.topology();
                state.topology = Some((Instant::now(), value.clone()));
                value
            }
        };
        let metrics = self.metrics.snapshot();
        let pool = self.pool.snapshot();
        let summary = json!({
            "version": env!("CARGO_PKG_VERSION"),
            "ready": !self.draining.load(Ordering::Acquire),
            "draining": self.draining.load(Ordering::Acquire),
            "uptime_secs": self.started.elapsed().as_secs(),
            "active_queries": pool.running,
            "queued_queries": pool.waiting,
            "connections": metrics.active_connections,
            "queries_total": metrics.queries_total,
            "queries_failed": metrics.queries_failed_total,
            "http_requests": metrics.http_requests_total,
            "http_failed": metrics.http_requests_failed_total,
            "p99_query_ms": p99_ms(&metrics.query_latency_buckets, metrics.query_latency_count),
            "topology": topology,
        });
        let json = serde_json::to_vec(&summary).unwrap_or_default();
        state.built = Some(Instant::now());
        if json != state.json {
            state.json = json;
            self.revision.fetch_add(1, Ordering::AcqRel);
        }
    }
}

/// The upper bound of the latency bucket that holds the 99th percentile.
fn p99_ms(buckets: &[u64], count: u64) -> Option<f64> {
    if count == 0 {
        return None;
    }
    let target = count - count / 100;
    let mut seen = 0u64;
    for (index, value) in buckets.iter().enumerate() {
        seen = seen.max(*value);
        if seen >= target {
            return crate::metrics::LATENCY_BUCKETS_MICROS
                .get(index)
                .map(|micros| *micros as f64 / 1000.0);
        }
    }
    None
}

impl FrameSource for LocalTelemetry {
    fn revision(&self) -> u64 {
        self.refresh();
        self.revision.load(Ordering::Acquire)
    }
    fn snapshot(&self) -> Vec<u8> {
        event(
            "telemetry",
            &self.summary(),
            self.revision.load(Ordering::Acquire),
        )
    }
    fn delta(&self, _since: u64) -> Option<Vec<u8>> {
        Some(self.snapshot())
    }
}

// ---------------------------------------------------------------- fleet hub

#[derive(Debug, Clone, Serialize)]
pub(crate) struct FleetCluster {
    pub(crate) name: String,
    pub(crate) is_local: bool,
    pub(crate) environment: ClusterEnvironment,
    /// `connected`, `connecting`, `reconnecting`, `unreachable`, or
    /// `auth_failed`.
    pub(crate) status: &'static str,
    pub(crate) rtt_ms: Option<u64>,
    pub(crate) last_event_us: i64,
    pub(crate) last_error: Option<String>,
    pub(crate) summary: Option<JsonValue>,
    /// The cluster dials in to publish; the hub cannot reach it, so it can
    /// be watched but not browsed.
    pub(crate) dial_in: bool,
    #[serde(skip)]
    revision: u64,
}

/// Why [`FleetHub::inbound_accept`] refused a dial-in publisher.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InboundAcceptError {
    NotReady,
    AtCapacity,
}

pub(crate) struct FleetHub {
    local: Arc<LocalTelemetry>,
    databases: Arc<crate::Databases>,
    runtime: Arc<ClusterRuntimeState>,
    clusters: RwLock<BTreeMap<String, FleetCluster>>,
    removed: Mutex<Vec<(u64, String)>>,
    /// Highest revision whose removal record was evicted from `removed`.
    /// Any delta request with `since < removed_floor` gets a full snapshot.
    removed_floor: AtomicU64,
    revision: AtomicU64,
    local_revision: AtomicU64,
    tokio: OnceLock<tokio::runtime::Runtime>,
    tasks: Mutex<HashMap<String, (u64, tokio::task::AbortHandle)>>,
    /// Clusters that dial in: link name to the generation of the one
    /// publisher connection currently accepted for it.
    inbound: Mutex<HashMap<String, u64>>,
    /// Async reader tasks currently reading dial-in publishers.
    inbound_tasks: Mutex<HashMap<u64, tokio::task::AbortHandle>>,
    inbound_seq: AtomicU64,
    /// Publisher reader tasks alive, including replaced ones winding down.
    inbound_readers: AtomicUsize,
}

impl FleetHub {
    pub(crate) fn new(
        local: Arc<LocalTelemetry>,
        databases: Arc<crate::Databases>,
        runtime: Arc<ClusterRuntimeState>,
    ) -> Arc<FleetHub> {
        Arc::new(FleetHub {
            local,
            databases,
            runtime,
            clusters: RwLock::new(BTreeMap::new()),
            removed: Mutex::new(Vec::new()),
            removed_floor: AtomicU64::new(0),
            revision: AtomicU64::new(1),
            local_revision: AtomicU64::new(u64::MAX),
            tokio: OnceLock::new(),
            tasks: Mutex::new(HashMap::new()),
            inbound: Mutex::new(HashMap::new()),
            inbound_tasks: Mutex::new(HashMap::new()),
            inbound_seq: AtomicU64::new(0),
            inbound_readers: AtomicUsize::new(0),
        })
    }

    fn fleet_runtime(&self) -> &tokio::runtime::Runtime {
        self.tokio.get_or_init(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .thread_name("spyd-fleet")
                .enable_all()
                .build()
                .expect("the fleet runtime starts")
        })
    }

    fn bump(&self) -> u64 {
        self.revision.fetch_add(1, Ordering::AcqRel) + 1
    }

    fn update(&self, name: &str, change: impl FnOnce(&mut FleetCluster)) {
        let revision = self.bump();
        let mut clusters = self.clusters.write();
        if let Some(cluster) = clusters.get_mut(name) {
            change(cluster);
            cluster.revision = revision;
        }
    }

    /// Fold this server's own summary in as the `local` cluster.
    fn refresh_local(&self) {
        let local_revision = FrameSource::revision(&*self.local);
        if self.local_revision.swap(local_revision, Ordering::AcqRel) == local_revision {
            return;
        }
        let summary = serde_json::from_slice::<JsonValue>(&self.local.summary()).ok();
        let revision = self.bump();
        self.clusters.write().insert(
            "local".to_owned(),
            FleetCluster {
                name: "local".to_owned(),
                is_local: true,
                environment: ClusterEnvironment::Local,
                status: "connected",
                rtt_ms: Some(0),
                last_event_us: now_us(),
                last_error: None,
                summary,
                dial_in: false,
                revision,
            },
        );
    }

    /// The whole fleet, local cluster first.
    pub(crate) fn snapshot_json(&self, offset: usize, limit: usize) -> JsonValue {
        self.refresh_local();
        let clusters = self.clusters.read();
        let total = clusters.len();
        let mut list: Vec<&FleetCluster> = clusters.values().collect();
        list.sort_by_key(|cluster| (!cluster.is_local, cluster.name.clone()));
        let page: Vec<&FleetCluster> = list.into_iter().skip(offset).take(limit).collect();
        json!({
            "revision": self.revision.load(Ordering::Acquire),
            "total": total,
            "clusters": page,
        })
    }

    /// Start, restart, or stop link watchers to match the catalog.
    pub(crate) fn reconcile(self: &Arc<Self>) {
        let database = self.databases.default_database();
        let Ok(catalog) = ShardCatalog::load(database.engine()) else {
            return;
        };
        let links: Vec<ClusterLink> = catalog.links.values().take(MAX_LINKS).cloned().collect();
        let mut tasks = self.tasks.lock();
        let wanted: HashMap<&str, u64> = links
            .iter()
            .map(|link| (link.name.as_str(), link_hash(link)))
            .collect();
        let dialled: HashMap<&str, u64> = links
            .iter()
            .filter(|link| !is_inbound(link))
            .map(|link| (link.name.as_str(), link_hash(link)))
            .collect();
        tasks.retain(|name, (hash, handle)| {
            let keep = dialled.get(name.as_str()) == Some(hash);
            if !keep {
                handle.abort();
            }
            keep
        });
        {
            let mut clusters = self.clusters.write();
            let gone: Vec<String> = clusters
                .keys()
                .filter(|name| *name != "local" && !wanted.contains_key(name.as_str()))
                .cloned()
                .collect();
            if !gone.is_empty() {
                let revision = self.bump();
                let mut removed = self.removed.lock();
                for name in gone {
                    clusters.remove(&name);
                    removed.push((revision, name));
                }
                let excess = removed.len().saturating_sub(MAX_REMOVED);
                if excess > 0 {
                    if let Some((evicted_rev, _)) = removed.get(excess - 1) {
                        self.removed_floor.fetch_max(*evicted_rev, Ordering::AcqRel);
                    }
                    removed.drain(..excess);
                }
            }
        }
        // A publisher whose link was removed or stopped dialling in loses its
        // place; its reader notices within one poll step and exits.
        let inbound_names: Vec<&str> = links
            .iter()
            .filter(|link| is_inbound(link))
            .map(|link| link.name.as_str())
            .collect();
        self.inbound
            .lock()
            .retain(|name, _| inbound_names.contains(&name.as_str()));
        for link in links.iter().filter(|link| is_inbound(link)) {
            if self.clusters.read().contains_key(&link.name) {
                continue;
            }
            let revision = self.bump();
            self.clusters.write().insert(
                link.name.clone(),
                FleetCluster {
                    name: link.name.clone(),
                    is_local: false,
                    environment: link.environment,
                    status: "waiting",
                    rtt_ms: None,
                    last_event_us: 0,
                    last_error: None,
                    summary: None,
                    dial_in: true,
                    revision,
                },
            );
        }
        let links: Vec<ClusterLink> = links.into_iter().filter(|link| !is_inbound(link)).collect();
        if links.is_empty() {
            return;
        }
        let runtime = self.fleet_runtime();
        let total = links.len();
        for link in links {
            if tasks.contains_key(&link.name) {
                continue;
            }
            let revision = self.bump();
            self.clusters.write().insert(
                link.name.clone(),
                FleetCluster {
                    name: link.name.clone(),
                    is_local: false,
                    environment: link.environment,
                    status: "connecting",
                    rtt_ms: None,
                    last_event_us: 0,
                    last_error: None,
                    summary: None,
                    dial_in: false,
                    revision,
                },
            );
            let hash = link_hash(&link);
            let name = link.name.clone();
            let hub = Arc::clone(self);
            // Spread first connects over up to five seconds, in proportion
            // to how many links there are.
            let spread = (20 * total as u64).clamp(20, 5000);
            let handle = runtime
                .spawn(async move { hub.watch(link, spread).await })
                .abort_handle();
            tasks.insert(name, (hash, handle));
        }
    }

    /// Accept a publisher for the inbound link `name`, replacing any earlier
    /// connection for it. Atomically enforces `dial_in` and `MAX_PUBLISHERS`.
    pub(crate) fn inbound_accept(&self, name: &str) -> Result<u64, InboundAcceptError> {
        if !self
            .clusters
            .read()
            .get(name)
            .is_some_and(|cluster| !cluster.is_local && cluster.dial_in)
        {
            return Err(InboundAcceptError::NotReady);
        }
        let mut current = self.inbound_readers.load(Ordering::Acquire);
        loop {
            if current >= MAX_PUBLISHERS {
                return Err(InboundAcceptError::AtCapacity);
            }
            match self.inbound_readers.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => current = actual,
            }
        }
        let generation = self.inbound_seq.fetch_add(1, Ordering::AcqRel) + 1;
        self.inbound.lock().insert(name.to_owned(), generation);
        self.update(name, |cluster| {
            cluster.status = "connected";
            cluster.last_error = None;
        });
        Ok(generation)
    }

    /// Hand an accepted dial-in publisher socket to the shared async fleet
    /// runtime instead of spawning an OS thread per publisher.
    pub(crate) fn spawn_inbound_reader(
        self: &Arc<Self>,
        name: String,
        generation: u64,
        stream: crate::fleet_publish::InboundStream,
        buffered: Vec<u8>,
    ) {
        let hub = Arc::clone(self);
        let handle = self
            .fleet_runtime()
            .spawn(async move {
                crate::fleet_publish::read_publisher_async(hub, name, generation, stream, buffered)
                    .await;
            })
            .abort_handle();
        self.inbound_tasks.lock().insert(generation, handle);
    }

    /// Whether the reader holding `generation` is still the accepted one.
    pub(crate) fn inbound_current(&self, name: &str, generation: u64) -> bool {
        self.inbound.lock().get(name) == Some(&generation)
    }

    /// A summary a publisher sent.
    pub(crate) fn inbound_summary(&self, name: &str, generation: u64, summary: Option<JsonValue>) {
        if !self.inbound_current(name, generation) {
            return;
        }
        self.update(name, |cluster| {
            cluster.status = "connected";
            cluster.last_event_us = now_us();
            cluster.last_error = None;
            if summary.is_some() {
                cluster.summary = summary;
            }
        });
    }

    /// The publisher holding `generation` went away. Called exactly once
    /// for every generation `inbound_accept` returned.
    pub(crate) fn inbound_disconnected(&self, name: &str, generation: u64, reason: String) {
        self.inbound_tasks.lock().remove(&generation);
        self.inbound_readers.fetch_sub(1, Ordering::AcqRel);
        {
            let mut inbound = self.inbound.lock();
            if inbound.get(name) != Some(&generation) {
                return; // replaced by a newer connection
            }
            inbound.remove(name);
        }
        self.update(name, |cluster| {
            cluster.status = "reconnecting";
            cluster.last_error = Some(reason);
        });
    }

    /// Reconcile until `stop` is set.
    pub(crate) fn run(self: Arc<Self>, stop: Arc<AtomicBool>) {
        let mut next = Instant::now();
        while !stop.load(Ordering::Acquire) {
            if Instant::now() >= next {
                self.reconcile();
                next = Instant::now() + RECONCILE_INTERVAL;
            }
            std::thread::sleep(Duration::from_millis(200));
        }
        for (_, (_, handle)) in self.tasks.lock().drain() {
            handle.abort();
        }
        // Publisher readers see they are no longer wanted and are aborted.
        self.inbound.lock().clear();
        for (_, handle) in self.inbound_tasks.lock().drain() {
            handle.abort();
        }
    }

    /// Follow one link's telemetry stream for as long as the link exists.
    async fn watch(self: Arc<Self>, link: ClusterLink, spread_ms: u64) {
        tokio::time::sleep(Duration::from_millis(random_u64() % spread_ms.max(1))).await;
        let mut failures: u32 = 0;
        loop {
            let seeds = self.runtime.seed_health.lock().ordered_seeds(&link);
            let mut last_error = String::from("the link has no seeds");
            let mut auth_failed = false;
            for seed in &seeds {
                match self.follow(&link, seed).await {
                    Ok(()) => {
                        failures = 0;
                        last_error = "the stream ended".to_owned();
                    }
                    Err(StreamError::Auth(message)) => {
                        auth_failed = true;
                        last_error = message;
                        break;
                    }
                    Err(StreamError::Other(message)) => {
                        self.runtime.seed_health.lock().record_failure(
                            &link.name,
                            seed,
                            message.clone(),
                        );
                        last_error = message;
                    }
                }
            }
            failures = failures.saturating_add(1);
            let status = if auth_failed {
                "auth_failed"
            } else if failures >= 3 {
                "unreachable"
            } else {
                "reconnecting"
            };
            self.update(&link.name, |cluster| {
                cluster.status = status;
                cluster.last_error = Some(last_error);
            });
            // Exponential backoff with full jitter.
            let ceiling = Duration::from_millis(500)
                .saturating_mul(1u32 << failures.min(6))
                .min(MAX_BACKOFF);
            let millis = u64::try_from(ceiling.as_millis()).unwrap_or(30_000).max(1);
            tokio::time::sleep(Duration::from_millis(random_u64() % millis + 100)).await;
        }
    }

    /// Connect to `seed`, request the stream, and apply events until it ends.
    async fn follow(&self, link: &ClusterLink, seed: &str) -> Result<(), StreamError> {
        let endpoint = crate::outbound::OutboundEndpoint::parse(seed)
            .map_err(|e| StreamError::Other(e.to_string()))?;
        let options =
            link_outbound_options(Some(&self.runtime), link).map_err(StreamError::Other)?;
        let addresses: Vec<SocketAddr> = tokio::time::timeout(
            CONNECT_TIMEOUT,
            tokio::net::lookup_host((endpoint.host.as_str(), endpoint.port)),
        )
        .await
        .map_err(|_| StreamError::Other("name resolution timed out".to_owned()))?
        .map_err(|e| StreamError::Other(format!("name resolution failed: {e}")))?
        .collect();
        for address in &addresses {
            options
                .addresses
                .check(address.ip())
                .map_err(StreamError::Other)?;
        }
        let started = Instant::now();
        let mut last = String::from("the host resolved to no address");
        let mut tcp = None;
        for address in addresses {
            match tokio::time::timeout(CONNECT_TIMEOUT, tokio::net::TcpStream::connect(address))
                .await
            {
                Ok(Ok(stream)) => {
                    tcp = Some(stream);
                    break;
                }
                Ok(Err(error)) => last = error.to_string(),
                Err(_) => last = "connect timed out".to_owned(),
            }
        }
        let tcp = tcp.ok_or(StreamError::Other(last))?;
        let _ = tcp.set_nodelay(true);
        let token = if link.telemetry_token.is_empty() {
            &link.auth_token
        } else {
            &link.telemetry_token
        };
        let mut request = format!(
            "GET /v1/cluster/telemetry/stream HTTP/1.1\r\nHost: {}\r\nUser-Agent: spyddb-fleet\r\nAccept: text/event-stream\r\n",
            endpoint.authority
        );
        if !token.is_empty() {
            request.push_str("Authorization: Bearer ");
            request.push_str(token);
            request.push_str("\r\n");
        }
        request.push_str("\r\n");
        if endpoint.secure {
            let config = options.tls.client_config().map_err(StreamError::Other)?;
            let name = rustls::pki_types::ServerName::try_from(endpoint.host.clone())
                .map_err(|_| StreamError::Other("invalid TLS server name".to_owned()))?;
            let tls = tokio::time::timeout(
                CONNECT_TIMEOUT,
                tokio_rustls::TlsConnector::from(config).connect(name, tcp),
            )
            .await
            .map_err(|_| StreamError::Other("TLS handshake timed out".to_owned()))?
            .map_err(|e| StreamError::Other(format!("TLS handshake failed: {e}")))?;
            self.read_stream(link, seed, tls, request, started).await
        } else {
            self.read_stream(link, seed, tcp, request, started).await
        }
    }

    async fn read_stream<S>(
        &self,
        link: &ClusterLink,
        seed: &str,
        mut stream: S,
        request: String,
        started: Instant,
    ) -> Result<(), StreamError>
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    {
        stream
            .write_all(request.as_bytes())
            .await
            .map_err(|e| StreamError::Other(e.to_string()))?;
        let mut reader = BufReader::with_capacity(16 * 1024, stream);
        let status_line = read_line(&mut reader).await?;
        let status: u16 = status_line
            .split_whitespace()
            .nth(1)
            .and_then(|code| code.parse().ok())
            .ok_or_else(|| StreamError::Other("the peer did not answer HTTP".to_owned()))?;
        if status == 401 || status == 403 {
            return Err(StreamError::Auth(format!(
                "the linked cluster refused the credential (HTTP {status})"
            )));
        }
        if status != 200 {
            return Err(StreamError::Other(format!(
                "the stream answered HTTP {status}"
            )));
        }
        let mut headers = 0usize;
        loop {
            if read_line(&mut reader).await?.is_empty() {
                break; // end of headers
            }
            headers += 1;
            if headers > MAX_HEADERS {
                return Err(StreamError::Other(
                    "the stream answered with too many headers".to_owned(),
                ));
            }
        }
        let rtt = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        self.update(&link.name, |cluster| {
            cluster.status = "connected";
            cluster.rtt_ms = Some(rtt);
            cluster.last_error = None;
        });
        self.runtime
            .seed_health
            .lock()
            .record_success(&link.name, seed);
        let mut name = String::new();
        let mut data = String::new();
        loop {
            let line = read_line(&mut reader).await?;
            if line.is_empty() {
                if name == "telemetry" && !data.is_empty() {
                    let summary = serde_json::from_str::<JsonValue>(&data).ok();
                    self.update(&link.name, |cluster| {
                        cluster.status = "connected";
                        cluster.last_event_us = now_us();
                        cluster.summary = summary;
                    });
                }
                name.clear();
                data.clear();
            } else if let Some(value) = line.strip_prefix("event: ") {
                if value.len() > MAX_EVENT_NAME {
                    return Err(StreamError::Other("an event name is too long".to_owned()));
                }
                name = value.to_owned();
            } else if let Some(value) = line.strip_prefix("data: ") {
                let extra = value.len().saturating_add(usize::from(!data.is_empty()));
                if data.len().saturating_add(extra) > MAX_EVENT_BYTES {
                    return Err(StreamError::Other(
                        "an event payload is too large".to_owned(),
                    ));
                }
                if !data.is_empty() {
                    data.push('\n');
                }
                data.push_str(value);
            }
        }
    }
}

enum StreamError {
    Auth(String),
    Other(String),
}

async fn read_line<R: tokio::io::AsyncBufRead + Unpin>(
    reader: &mut R,
) -> Result<String, StreamError> {
    let mut buffer = Vec::new();
    let read = tokio::time::timeout(READ_IDLE, async {
        loop {
            let available = reader.fill_buf().await?;
            if available.is_empty() {
                return Ok::<bool, std::io::Error>(false);
            }
            match available.iter().position(|byte| *byte == b'\n') {
                Some(end) => {
                    buffer.extend_from_slice(&available[..end]);
                    reader.consume(end + 1);
                    return Ok(true);
                }
                None => {
                    let length = available.len();
                    buffer.extend_from_slice(available);
                    reader.consume(length);
                    if buffer.len() > MAX_LINE {
                        return Err(std::io::Error::other("an event line is too long"));
                    }
                }
            }
        }
    })
    .await
    .map_err(|_| StreamError::Other("the stream went quiet".to_owned()))?
    .map_err(|e| StreamError::Other(e.to_string()))?;
    if !read {
        return Err(StreamError::Other("the stream closed".to_owned()));
    }
    if buffer.last() == Some(&b'\r') {
        buffer.pop();
    }
    String::from_utf8(buffer).map_err(|_| StreamError::Other("the stream is not UTF-8".to_owned()))
}

/// Settings that require a reconnect when they change.
/// A link whose cluster dials in rather than being dialled.
pub(crate) fn is_inbound(link: &ClusterLink) -> bool {
    link.inbound_user.is_some() && link.seed_urls.is_empty()
}

fn link_hash(link: &ClusterLink) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    link.seed_urls.hash(&mut hasher);
    link.auth_token.hash(&mut hasher);
    link.telemetry_token.hash(&mut hasher);
    link.ca_cert_pem.hash(&mut hasher);
    link.certificate_pin.hash(&mut hasher);
    link.pin_only.hash(&mut hasher);
    hasher.finish()
}

impl FrameSource for FleetHub {
    fn revision(&self) -> u64 {
        self.refresh_local();
        self.revision.load(Ordering::Acquire)
    }

    fn snapshot(&self) -> Vec<u8> {
        let body = self.snapshot_json(0, usize::MAX);
        event(
            "snapshot",
            body.to_string().as_bytes(),
            self.revision.load(Ordering::Acquire),
        )
    }

    fn delta(&self, since: u64) -> Option<Vec<u8>> {
        // If older removals were evicted past `since`, resynchronize the
        // lagging subscriber with a full snapshot so it never retains a
        // deleted cluster indefinitely.
        if since < self.removed_floor.load(Ordering::Acquire) {
            return Some(self.snapshot());
        }
        let clusters: Vec<FleetCluster> = self
            .clusters
            .read()
            .values()
            .filter(|cluster| cluster.revision > since)
            .cloned()
            .collect();
        let removed: Vec<String> = self
            .removed
            .lock()
            .iter()
            .filter(|(revision, _)| *revision > since)
            .map(|(_, name)| name.clone())
            .collect();
        if clusters.is_empty() && removed.is_empty() {
            return None;
        }
        let revision = self.revision.load(Ordering::Acquire);
        let body = json!({ "revision": revision, "clusters": clusters, "removed": removed });
        Some(event("clusters", body.to_string().as_bytes(), revision))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stream_hub::{StreamHub, StreamKind};
    use std::io::Write;

    #[derive(Clone, Default)]
    struct Sink(Arc<Mutex<usize>>);
    impl Write for Sink {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            *self.0.lock() += buf.len();
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    fn summary(i: usize) -> JsonValue {
        json!({
            "version": "0.1.0", "ready": true, "draining": false, "uptime_secs": i,
            "active_queries": i % 17, "queued_queries": 0, "connections": 40,
            "queries_total": i * 1000, "queries_failed": i, "http_requests": i * 900,
            "http_failed": 3, "p99_query_ms": 12.5,
            "topology": { "node_id": format!("node-{i}"), "generation": 9, "nodes": 6,
                "healthy_nodes": 6, "sharded_collections": 12, "shards": 96, "links": 3,
                "ccr_subscriptions": 4, "ccr_errors": 0, "migrations": 0,
                "security": { "version": 41, "fingerprint": "a".repeat(64), "sync_enabled": true },
                "databases": 3 }
        })
    }

    /// Measures the hub at fleet scale. Run with `--nocapture` to see figures.
    #[test]
    fn a_large_fleet_is_cheap_to_fan_out() {
        let directory = tempfile::TempDir::new().unwrap();
        let mut config = spyd_core::config::SpydConfig::default();
        config.storage.data_dir = directory.path().join("store");
        let database = Arc::new(spyd_query::Database::open(&config).unwrap());
        let databases = Arc::new(crate::Databases::new("spyddb", database));
        let local = LocalTelemetry::new(
            Arc::clone(&databases),
            Arc::new(Metrics::default()),
            spyd_query::pool::StatementPool::new(spyd_query::pool::PoolConfig::new(1, 1)),
            Arc::new(AtomicBool::new(false)),
        );
        let hub = FleetHub::new(local, databases, Arc::new(ClusterRuntimeState::default()));
        const CLUSTERS: usize = 2000;
        const VIEWERS: usize = 50;
        const CHANGED: usize = 200;
        for i in 0..CLUSTERS {
            let revision = hub.bump();
            hub.clusters.write().insert(
                format!("cluster-{i:05}"),
                FleetCluster {
                    name: format!("cluster-{i:05}"),
                    is_local: false,
                    environment: ClusterEnvironment::Production,
                    status: "connected",
                    rtt_ms: Some(12),
                    last_event_us: now_us(),
                    last_error: None,
                    summary: Some(summary(i)),
                    dial_in: false,
                    revision,
                },
            );
        }
        let streams = StreamHub::new(VIEWERS);
        streams.register(StreamKind::Fleet, Arc::clone(&hub) as Arc<dyn FrameSource>);
        let sinks: Vec<Sink> = (0..VIEWERS).map(|_| Sink::default()).collect();
        for sink in &sinks {
            streams.adopt(StreamKind::Fleet, Box::new(sink.clone()));
        }

        let started = Instant::now();
        streams.tick(); // every viewer gets the snapshot
        let snapshot_tick = started.elapsed();
        let snapshot_bytes = *sinks[0].0.lock();

        for i in 0..CHANGED {
            hub.update(&format!("cluster-{i:05}"), |cluster| {
                cluster.summary = Some(summary(i + 1));
            });
        }
        let before = *sinks[0].0.lock();
        let started = Instant::now();
        streams.tick(); // one shared delta of the changed clusters
        let delta_tick = started.elapsed();
        let delta_bytes = *sinks[0].0.lock() - before;

        let started = Instant::now();
        streams.tick(); // nothing changed: no frame built, nothing written
        let idle_tick = started.elapsed();
        let idle_bytes = *sinks[0].0.lock() - before - delta_bytes;

        println!(
            "fleet of {CLUSTERS} clusters, {VIEWERS} viewers: snapshot tick {snapshot_tick:?} \
             ({snapshot_bytes} bytes each), delta of {CHANGED} changed {delta_tick:?} \
             ({delta_bytes} bytes each), idle tick {idle_tick:?} ({idle_bytes} bytes)"
        );
        assert!(delta_bytes > 0 && delta_bytes < snapshot_bytes / 4);
        assert_eq!(idle_bytes, 0);
        // Generous bounds for a debug build; the point is that the frame is
        // built once, not once per viewer.
        assert!(snapshot_tick < Duration::from_secs(2), "{snapshot_tick:?}");
        assert!(delta_tick < Duration::from_millis(500), "{delta_tick:?}");
    }

    #[test]
    fn lagging_viewer_gets_snapshot_when_removed_log_wraps() {
        let directory = tempfile::TempDir::new().unwrap();
        let mut config = spyd_core::config::SpydConfig::default();
        config.storage.data_dir = directory.path().join("store");
        let database = Arc::new(spyd_query::Database::open(&config).unwrap());
        let databases = Arc::new(crate::Databases::new("spyddb", database));
        let local = LocalTelemetry::new(
            Arc::clone(&databases),
            Arc::new(Metrics::default()),
            spyd_query::pool::StatementPool::new(spyd_query::pool::PoolConfig::new(1, 1)),
            Arc::new(AtomicBool::new(false)),
        );
        let hub = FleetHub::new(local, databases, Arc::new(ClusterRuntimeState::default()));
        // Simulate evicted removal records past revision 50.
        hub.removed_floor.store(50, Ordering::Release);
        let frame = hub.delta(10).expect("lagging cursor triggers resync");
        let text = String::from_utf8_lossy(&frame);
        assert!(text.contains("event: snapshot"), "{text}");
    }

    #[test]
    fn inbound_accept_requires_dial_in_and_enforces_capacity() {
        let directory = tempfile::TempDir::new().unwrap();
        let mut config = spyd_core::config::SpydConfig::default();
        config.storage.data_dir = directory.path().join("store");
        let database = Arc::new(spyd_query::Database::open(&config).unwrap());
        let databases = Arc::new(crate::Databases::new("spyddb", database));
        let local = LocalTelemetry::new(
            Arc::clone(&databases),
            Arc::new(Metrics::default()),
            spyd_query::pool::StatementPool::new(spyd_query::pool::PoolConfig::new(1, 1)),
            Arc::new(AtomicBool::new(false)),
        );
        let hub = FleetHub::new(local, databases, Arc::new(ClusterRuntimeState::default()));
        hub.clusters.write().insert(
            "pulled".to_owned(),
            FleetCluster {
                name: "pulled".to_owned(),
                is_local: false,
                environment: ClusterEnvironment::Staging,
                status: "connecting",
                rtt_ms: None,
                last_event_us: 0,
                last_error: None,
                summary: None,
                dial_in: false,
                revision: 2,
            },
        );
        hub.clusters.write().insert(
            "edge".to_owned(),
            FleetCluster {
                name: "edge".to_owned(),
                is_local: false,
                environment: ClusterEnvironment::Staging,
                status: "waiting",
                rtt_ms: None,
                last_event_us: 0,
                last_error: None,
                summary: None,
                dial_in: true,
                revision: 3,
            },
        );
        assert_eq!(
            hub.inbound_accept("pulled"),
            Err(InboundAcceptError::NotReady)
        );
        hub.inbound_readers.store(MAX_PUBLISHERS, Ordering::Release);
        assert_eq!(
            hub.inbound_accept("edge"),
            Err(InboundAcceptError::AtCapacity)
        );
        hub.inbound_readers.store(0, Ordering::Release);
        let generation = hub.inbound_accept("edge").expect("dial-in accepted");
        assert!(hub.inbound_current("edge", generation));
        hub.inbound_disconnected("edge", generation, "done".to_owned());
        assert_eq!(hub.inbound_readers.load(Ordering::Acquire), 0);
    }
}
