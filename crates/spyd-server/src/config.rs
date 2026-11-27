//! The on-disk server configuration.
//!
//! The configuration deliberately separates the engine settings from the
//! credential table. A deployment can keep the file private and mount the
//! tokens from a secret manager, or use the binary's environment overrides in
//! a container. TLS material is loaded before the listener binds, so a
//! deployment cannot start in plaintext by accident.

use std::net::ToSocketAddrs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};

/// How often the idle sweep runs when the configuration names no interval.
fn default_sweep_millis() -> u64 {
    30_000
}

/// The same default, for the runtime configuration's own serde attribute.
pub(crate) fn default_sweep_millis_public() -> u64 {
    default_sweep_millis()
}
use spyd_core::config::{Environment, SpydConfig};
use spyd_core::{SpydError, SpydResult};

use crate::{
    ClientIdentity, IdentityConfig, ReplicaRole, ScramIdentity, ServerConfig, TenantQuota,
    WorkloadQuota,
};

/// One node of a Raft cluster, as its configuration file describes it.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RaftFiles {
    /// This node's identifier, which every other node names it by.
    pub id: u64,
    /// The cluster, as sixteen bytes written in hexadecimal.
    ///
    /// Every node of one cluster carries the same value; a node that names a
    /// different cluster is refused rather than silently joining.
    pub cluster_id: String,
    /// The voters, including this node.
    pub voters: Vec<u64>,
    /// Where Raft peers connect to this node, such as `127.0.0.1:7001`.
    pub peer_bind: String,
    /// The other voters, each with the address and the certificate pin.
    pub peers: Vec<RaftPeerFiles>,
    /// PEM certificate chain this node presents to its peers.
    pub certificate: PathBuf,
    /// PEM private key for that certificate.
    pub private_key: PathBuf,
    /// PEM CA that verifies each peer's certificate.
    pub client_ca: PathBuf,
    /// SHA-256 of the initial application image, as hexadecimal.
    ///
    /// Every voter must be seeded with the same image; a node whose store
    /// differs is refused rather than combined.
    #[serde(default)]
    pub bootstrap_digest: Option<String>,
    /// How long a peer call may take, in milliseconds.
    #[serde(default = "default_raft_timeout")]
    pub request_timeout_millis: u64,
    /// Further databases this server hosts, each replicated as its own Raft
    /// group over the same peer transport (Multi-Raft). The main database is
    /// group 0; every entry here names a database, a nonzero group, and that
    /// group's voters, which must be a subset of `voters`.
    #[serde(default)]
    pub groups: Vec<RaftGroupFiles>,
    /// How long one Raft tick is, in milliseconds.
    #[serde(default = "default_raft_tick")]
    pub tick_millis: u64,
}

/// One further database replicated as its own Raft group.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RaftGroupFiles {
    /// The database name, as clients select it (`x-spyd-database`,
    /// `UseDatabase`). Its files live under `<data_dir>/groups/<name>`.
    pub database: String,
    /// The group, unique and nonzero. Every voter configures the same value.
    pub group_id: u64,
    /// The voters of this group: a subset of the server's voters, at least
    /// one of them this node.
    pub voters: Vec<u64>,
    /// SHA-256 of the group database's initial image, as hexadecimal.
    #[serde(default)]
    pub bootstrap_digest: Option<String>,
}

/// One peer of a Raft node.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RaftPeerFiles {
    /// The peer's node identifier.
    pub id: u64,
    /// Where it accepts peer connections.
    pub address: String,
    /// The DNS name or IP SAN its certificate carries.
    pub server_name: String,
    /// SHA-256 of its leaf certificate, as hexadecimal.
    pub certificate_pin: String,
}

impl RaftFiles {
    /// Start this node, attach it to `database`, and answer its node.
    ///
    /// Every check runs before anything is attached, so a section that cannot
    /// form a working node is refused by the statement that read it rather than
    /// at the first write. The certificate and key are this node's own; each
    /// peer's pin is what authorizes that peer, because a shared CA alone does
    /// not say which cluster a certificate belongs to.
    pub fn start(&self, database: &spyd_query::Database) -> SpydResult<spyd_raft::Node> {
        self.validate()?;
        let transport = self.bind_transport()?;
        let node = self.start_node(
            database,
            0,
            self.cluster_bytes()?,
            &self.voters,
            self.bootstrap_digest.as_deref(),
            &transport,
        )?;
        Ok(node)
    }

    /// Start the main database (group 0) and every configured group database
    /// over one mutual-TLS peer transport.
    ///
    /// `groups` pairs each configured [`RaftGroupFiles`] with its opened
    /// database; a configured group without a database, or a database for a
    /// group that is not configured, is refused before anything starts. Each
    /// group has its own log, election, and leader, so a slow or failed
    /// group never stalls another, and every group's frames carry its own
    /// derived cluster identity so one group's messages can never satisfy
    /// another's configuration check.
    pub fn start_replication(
        &self,
        main: &spyd_query::Database,
        groups: &[(String, std::sync::Arc<spyd_query::Database>)],
    ) -> SpydResult<ReplicationCluster> {
        self.validate()?;
        for group in self
            .groups
            .iter()
            .filter(|group| group.voters.contains(&self.id))
        {
            if !groups.iter().any(|(name, _)| *name == group.database) {
                return Err(SpydError::InvalidArgument(format!(
                    "the replicated database `{}` was not opened",
                    group.database
                )));
            }
        }
        for (name, _) in groups {
            if !self.groups.iter().any(|group| group.database == *name) {
                return Err(SpydError::InvalidArgument(format!(
                    "the database `{name}` has no replication group configured"
                )));
            }
        }
        let transport = self.bind_transport()?;
        let base = self.cluster_bytes()?;
        let main_node = self.start_node(
            main,
            0,
            base,
            &self.voters,
            self.bootstrap_digest.as_deref(),
            &transport,
        )?;
        let mut started = Vec::with_capacity(self.groups.len());
        for group in &self.groups {
            if !group.voters.contains(&self.id) {
                continue;
            }
            let database = groups
                .iter()
                .find(|(name, _)| *name == group.database)
                .map(|(_, database)| std::sync::Arc::clone(database))
                .expect("checked above");
            let node = self.start_node(
                &database,
                group.group_id,
                spyd_raft::multiraft::derive_group_cluster_id(base, group.group_id),
                &group.voters,
                group.bootstrap_digest.as_deref(),
                &transport,
            )?;
            started.push(ReplicatedGroup {
                database_name: group.database.clone(),
                group_id: group.group_id,
                database,
                node: parking_lot::Mutex::new(Some(node)),
            });
        }
        Ok(ReplicationCluster {
            node_id: self.id,
            transport,
            main: parking_lot::Mutex::new(Some(main_node)),
            groups: started,
        })
    }

    fn bind_transport(&self) -> SpydResult<std::sync::Arc<spyd_raft::network::NetworkTransport>> {
        use spyd_raft::network::{NetworkConfig, NetworkTransport, Peer, TlsIdentity};
        let certificate = crate::read_certificates(&self.certificate)?;
        let key = crate::read_private_key(&self.private_key)?;
        let roots = {
            let mut roots = rustls::RootCertStore::empty();
            for authority in crate::read_certificates(&self.client_ca)? {
                roots.add(authority).map_err(|error| {
                    SpydError::InvalidArgument(format!(
                        "the replication CA cannot be trusted: {error}"
                    ))
                })?;
            }
            roots
        };
        let identity = TlsIdentity {
            certificates: certificate,
            key,
            roots,
        };
        let bind = self.peer_bind.parse().map_err(|error| {
            SpydError::InvalidArgument(format!(
                "`{}` is not a peer bind address: {error}",
                self.peer_bind
            ))
        })?;
        let peers = self
            .peers
            .iter()
            .map(|peer| {
                Ok(Peer {
                    id: peer.id,
                    address: peer.address.parse().map_err(|error| {
                        SpydError::InvalidArgument(format!(
                            "`{}` is not the address of peer {}: {error}",
                            peer.address, peer.id
                        ))
                    })?,
                    server_name: peer.server_name.clone(),
                    certificate_pin: hex_bytes::<32>(&peer.certificate_pin).ok_or_else(|| {
                        SpydError::InvalidArgument(format!(
                            "the certificate pin of peer {} is not hexadecimal",
                            peer.id
                        ))
                    })?,
                })
            })
            .collect::<SpydResult<Vec<_>>>()?;
        let transport = NetworkTransport::bind(NetworkConfig::new(self.id, bind, peers), identity)
            .map_err(|error| {
                SpydError::InvalidArgument(format!(
                    "the replication transport cannot bind: {error}"
                ))
            })?;
        Ok(std::sync::Arc::new(transport))
    }

    /// Start one group's node on `database` and attach it to `transport`.
    fn start_node(
        &self,
        database: &spyd_query::Database,
        group_id: u64,
        cluster_id: [u8; 16],
        voters: &[u64],
        bootstrap_digest: Option<&str>,
        transport: &std::sync::Arc<spyd_raft::network::NetworkTransport>,
    ) -> SpydResult<spyd_raft::Node> {
        let mut node_config = spyd_raft::NodeConfig::new(self.id, cluster_id, voters.to_vec());
        node_config.bootstrap_digest = bootstrap_digest.and_then(hex_bytes::<32>);
        node_config.tick = std::time::Duration::from_millis(self.tick_millis);
        node_config.request_timeout = std::time::Duration::from_millis(self.request_timeout_millis);
        let link: std::sync::Arc<dyn spyd_raft::Transport> = if group_id == 0 {
            transport.clone()
        } else {
            let shared: std::sync::Arc<dyn spyd_raft::GroupTransport> = transport.clone();
            spyd_raft::multiraft::group_transport(group_id, shared)
        };
        let node =
            spyd_raft::Node::start(node_config, database.engine(), link).map_err(|error| {
                SpydError::InvalidArgument(format!(
                    "replication of group {group_id} cannot start: {error}"
                ))
            })?;
        let attached = if group_id == 0 {
            transport.attach(node.mailbox())
        } else {
            transport.attach_group(group_id, node.mailbox())
        };
        attached.map_err(|error| {
            SpydError::InvalidArgument(format!(
                "the replication transport cannot attach group {group_id}: {error}"
            ))
        })?;
        Ok(node)
    }

    /// Refuse a section that could not form a working node.
    pub fn validate(&self) -> SpydResult<()> {
        if self.id == 0 {
            return Err(SpydError::InvalidArgument(
                "a replication node identifier is not zero".to_owned(),
            ));
        }
        let cluster = self.cluster_bytes()?;
        if cluster == [0u8; 16] {
            return Err(SpydError::InvalidArgument(
                "a replication cluster identifier is sixteen nonzero bytes".to_owned(),
            ));
        }
        if self.voters.is_empty() || !self.voters.contains(&self.id) {
            return Err(SpydError::InvalidArgument(format!(
                "the voters must name this node ({}); they are {:?}",
                self.id, self.voters
            )));
        }
        if self.voters.len() != self.peers.len() + 1 {
            return Err(SpydError::InvalidArgument(format!(
                "{} voters need {} peers besides this node, and {} are configured",
                self.voters.len(),
                self.voters.len().saturating_sub(1),
                self.peers.len()
            )));
        }
        let mut seen = std::collections::HashSet::new();
        for peer in &self.peers {
            if peer.id == self.id {
                return Err(SpydError::InvalidArgument(
                    "a peer must not name this node; its own identity is `id`".to_owned(),
                ));
            }
            if !self.voters.contains(&peer.id) {
                return Err(SpydError::InvalidArgument(format!(
                    "peer {} is not one of the voters {:?}",
                    peer.id, self.voters
                )));
            }
            if !seen.insert(peer.id) {
                return Err(SpydError::InvalidArgument(format!(
                    "peer {} is configured twice",
                    peer.id
                )));
            }
            if hex_bytes::<32>(&peer.certificate_pin).is_none() {
                return Err(SpydError::InvalidArgument(format!(
                    "the certificate pin of peer {} is 64 hexadecimal characters",
                    peer.id
                )));
            }
        }
        if self
            .bootstrap_digest
            .as_ref()
            .is_some_and(|digest| hex_bytes::<32>(digest).is_none())
        {
            return Err(SpydError::InvalidArgument(
                "the bootstrap digest is 64 hexadecimal characters".to_owned(),
            ));
        }
        let mut group_ids = std::collections::HashSet::new();
        let mut group_names = std::collections::HashSet::new();
        for group in &self.groups {
            if group.group_id == 0 || !group_ids.insert(group.group_id) {
                return Err(SpydError::InvalidArgument(format!(
                    "replication group {} must be nonzero and unique (0 is the main database)",
                    group.group_id
                )));
            }
            if group.database.is_empty()
                || !group
                    .database
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
                || !group_names.insert(group.database.clone())
            {
                return Err(SpydError::InvalidArgument(format!(
                    "replicated database `{}` needs a unique name of letters, digits, `_` or `-`",
                    group.database
                )));
            }
            if group.voters.is_empty()
                || group
                    .voters
                    .iter()
                    .any(|voter| !self.voters.contains(voter))
            {
                return Err(SpydError::InvalidArgument(format!(
                    "the voters of group {} must be a nonempty subset of {:?}",
                    group.group_id, self.voters
                )));
            }
            if group
                .bootstrap_digest
                .as_ref()
                .is_some_and(|digest| hex_bytes::<32>(digest).is_none())
            {
                return Err(SpydError::InvalidArgument(format!(
                    "the bootstrap digest of group {} is 64 hexadecimal characters",
                    group.group_id
                )));
            }
        }
        if self.request_timeout_millis == 0 || self.request_timeout_millis > 60_000 {
            return Err(SpydError::InvalidArgument(
                "a replication request timeout is 1..=60000 milliseconds".to_owned(),
            ));
        }
        if self.tick_millis == 0 || self.tick_millis > 1_000 {
            return Err(SpydError::InvalidArgument(
                "a replication tick is 1..=1000 milliseconds".to_owned(),
            ));
        }
        Ok(())
    }

    /// The cluster identifier, as sixteen bytes.
    pub fn cluster_bytes(&self) -> SpydResult<[u8; 16]> {
        hex_bytes::<16>(&self.cluster_id).ok_or_else(|| {
            SpydError::InvalidArgument(
                "a replication cluster identifier is 32 hexadecimal characters".to_owned(),
            )
        })
    }
}

/// One replicated database other than the main one.
pub struct ReplicatedGroup {
    database_name: String,
    group_id: u64,
    database: std::sync::Arc<spyd_query::Database>,
    node: parking_lot::Mutex<Option<spyd_raft::Node>>,
}

/// The Raft groups this server takes part in, over one peer transport.
///
/// Dropping it, or calling [`ReplicationCluster::shutdown`], stops every
/// group's worker before the transport, so no worker sends into a closed
/// transport.
pub struct ReplicationCluster {
    node_id: u64,
    transport: std::sync::Arc<spyd_raft::network::NetworkTransport>,
    main: parking_lot::Mutex<Option<spyd_raft::Node>>,
    groups: Vec<ReplicatedGroup>,
}

/// The state of one Raft group on this server.
#[derive(Debug, Clone, Serialize)]
pub struct GroupReport {
    pub group_id: u64,
    pub database: Option<String>,
    pub node_id: u64,
    pub voters: Vec<u64>,
    pub term: u64,
    pub leader: u64,
    pub is_leader: bool,
    pub committed: u64,
    pub applied: u64,
    pub failure: Option<String>,
}

impl ReplicationCluster {
    /// This server's node identifier.
    pub fn node_id(&self) -> u64 {
        self.node_id
    }

    /// The opened database of every replicated group, by name.
    pub fn group_databases(&self) -> Vec<(String, std::sync::Arc<spyd_query::Database>)> {
        self.groups
            .iter()
            .map(|group| {
                (
                    group.database_name.clone(),
                    std::sync::Arc::clone(&group.database),
                )
            })
            .collect()
    }

    /// Every group's state, the main database first.
    pub fn reports(&self) -> Vec<GroupReport> {
        let report = |group_id: u64, database: Option<String>, node: &spyd_raft::Node| {
            let status = node.status();
            GroupReport {
                group_id,
                database,
                node_id: self.node_id,
                voters: node.voters(),
                term: status.term,
                leader: status.leader,
                is_leader: status.is_leader,
                committed: status.committed,
                applied: status.applied,
                failure: status.failure,
            }
        };
        let mut out = Vec::with_capacity(self.groups.len() + 1);
        if let Some(node) = self.main.lock().as_ref() {
            out.push(report(0, None, node));
        }
        for group in &self.groups {
            if let Some(node) = group.node.lock().as_ref() {
                out.push(report(
                    group.group_id,
                    Some(group.database_name.clone()),
                    node,
                ));
            }
        }
        out
    }

    /// Add or remove a voter of `group_id` through that group's log.
    pub fn change_voter(&self, group_id: u64, target: u64, add: bool) -> SpydResult<()> {
        self.with_node(group_id, |node| node.change_voter(target, add))
    }

    /// Ask this node to stand for election in `group_id`.
    pub fn campaign(&self, group_id: u64) -> SpydResult<()> {
        self.with_node(group_id, spyd_raft::Node::campaign)
    }

    /// Hand leadership of `group_id` to `target`.
    pub fn transfer_leadership(&self, group_id: u64, target: u64) -> SpydResult<()> {
        self.with_node(group_id, |node| node.transfer_leadership(target))
    }

    fn with_node<T>(
        &self,
        group_id: u64,
        f: impl FnOnce(&spyd_raft::Node) -> SpydResult<T>,
    ) -> SpydResult<T> {
        let guard = if group_id == 0 {
            self.main.lock()
        } else {
            self.groups
                .iter()
                .find(|group| group.group_id == group_id)
                .ok_or_else(|| {
                    SpydError::InvalidArgument(format!(
                        "this server is not in Raft group {group_id}"
                    ))
                })?
                .node
                .lock()
        };
        let node = guard.as_ref().ok_or_else(|| {
            SpydError::InvalidArgument(format!("Raft group {group_id} is stopped"))
        })?;
        f(node)
    }

    /// Stop every group, then the transport.
    pub fn shutdown(&self) {
        for group in &self.groups {
            if let Some(mut node) = group.node.lock().take() {
                node.shutdown();
            }
        }
        if let Some(mut node) = self.main.lock().take() {
            node.shutdown();
        }
        self.transport.shutdown();
    }
}

impl Drop for ReplicationCluster {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// Read `N` bytes of hexadecimal, or `None` when the text is not that.
fn hex_bytes<const N: usize>(text: &str) -> Option<[u8; N]> {
    if text.len() != N * 2 || !text.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    let mut out = [0u8; N];
    for (index, pair) in text.as_bytes().chunks_exact(2).enumerate() {
        let high = (pair[0] as char).to_digit(16)? as u8;
        let low = (pair[1] as char).to_digit(16)? as u8;
        out[index] = (high << 4) | low;
    }
    Some(out)
}

fn default_raft_timeout() -> u64 {
    3000
}

fn default_raft_tick() -> u64 {
    50
}

/// Files that make up a TLS listener.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TlsFiles {
    /// PEM certificate chain.
    pub certificate: PathBuf,
    /// PEM private key.
    pub private_key: PathBuf,
    /// PEM CA used to verify client certificates when `mtls` is true.
    #[serde(default)]
    pub client_ca: Option<PathBuf>,
    /// Require a client certificate.
    #[serde(default)]
    pub mtls: bool,
}

/// The JSON file accepted by `spyd-server --config`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerFileConfig {
    /// Directory that owns the data, WAL, audit log, and spill files.
    #[serde(default = "default_data_dir")]
    pub data_dir: PathBuf,
    /// Deployment environment. Production applies the engine's security gate.
    #[serde(default)]
    pub environment: Environment,
    /// Address to bind. Use a loopback address for plaintext development.
    #[serde(default = "default_bind")]
    pub bind_address: String,
    /// TCP port. Zero asks the operating system for a free port.
    #[serde(default = "default_port")]
    pub port: u16,
    /// Optional loopback address for health and metrics.
    #[serde(default)]
    pub metrics_bind: Option<String>,
    /// This server's replication role, when it serves a copy of another
    /// server's data.
    ///
    /// A standalone server omits the section. With it, reads that opt in with
    /// `consistency eventual` are answered locally and writes are refused with
    /// the primary's address.
    #[serde(default)]
    pub replica: Option<ReplicaRole>,
    /// Optional OTLP/HTTP collector base address.
    #[serde(default)]
    pub otlp_endpoint: Option<String>,
    /// The S3-compatible store that `s3://` locations read through.
    #[serde(default)]
    pub s3: Option<crate::ServerS3Config>,
    /// The Kafka cluster that `USING kafka` declarations read.
    #[serde(default)]
    pub kafka_bootstrap: Option<String>,
    /// How often the data streams' lifecycle policies run. Unset disables it.
    #[serde(default)]
    pub lifecycle_interval_secs: Option<u64>,
    /// How often the ingestion pipelines poll. Unset disables it.
    #[serde(default)]
    pub pipeline_interval_secs: Option<u64>,
    /// How often the transforms run. Unset disables it.
    #[serde(default)]
    pub transform_interval_secs: Option<u64>,
    /// How often the stream jobs run. Unset disables it.
    #[serde(default)]
    pub stream_job_interval_secs: Option<u64>,
    /// How often synthetic HTTP/TCP monitors run. Unset disables background execution.
    #[serde(default)]
    pub synthetics_interval_secs: Option<u64>,
    /// How often Cross-Cluster Replication (CCR) syncs remote change streams. Unset disables background execution.
    #[serde(default)]
    pub ccr_interval_secs: Option<u64>,
    /// How often alerting and SLO rules evaluate in the background. Unset disables background evaluation.
    #[serde(default)]
    pub alert_eval_interval_secs: Option<u64>,
    /// Tail-based sampling policy for OTLP trace ingestion.
    #[serde(default)]
    pub tail_sampling: crate::otlp_ingest::TailSamplingPolicy,
    /// Maximum number of simultaneous connections.
    #[serde(default)]
    pub max_connections: Option<usize>,
    /// Optional directory refreshed by the background WAL archiver.
    #[serde(default)]
    pub wal_archive_dir: Option<PathBuf>,
    /// Seconds between background WAL archive refreshes.
    #[serde(default = "default_wal_interval")]
    pub wal_archive_interval_secs: u64,
    /// TLS material. Production configurations must set this.
    #[serde(default)]
    pub tls: Option<TlsFiles>,
    /// Per-tenant connection and active-query limits.
    #[serde(default)]
    pub tenant_quotas: Vec<TenantQuota>,
    /// Per-workload connection and active-query limits.
    #[serde(default)]
    pub workload_quotas: Vec<WorkloadQuota>,
    /// Failed authentications allowed per peer per window.
    #[serde(default)]
    pub auth_failure_limit: Option<usize>,
    /// Window for the authentication failure limiter.
    #[serde(default)]
    pub auth_failure_window: Option<Duration>,
    /// How long a database may go without a statement before it is closed, in
    /// milliseconds. Zero, the default, keeps every database open.
    #[serde(default)]
    pub idle_suspend_millis: u64,
    /// How often the idle sweep runs, in milliseconds.
    #[serde(default = "default_sweep_millis")]
    pub idle_sweep_millis: u64,
    /// Whether the default database may be suspended.
    #[serde(default)]
    pub suspend_default_database: bool,
    /// Require process memory to be locked against swap with `mlockall`.
    ///
    /// When true, the server fails to start if the host's memlock limit or
    /// `CAP_IPC_LOCK` cannot cover the process instead of silently degrading.
    #[serde(default)]
    pub lock_memory: bool,
    /// Accepted token credentials.
    #[serde(default)]
    pub tokens: Vec<ClientIdentity>,
    /// Accepted SCRAM credentials.
    #[serde(default)]
    pub scram: Vec<ScramIdentity>,
    /// Optional addressing for the authenticated HTTP query API.
    #[serde(default)]
    pub http_bind: Option<String>,
    /// Optional PostgreSQL-wire listener address.
    #[serde(default)]
    pub pgwire_bind: Option<String>,
    /// Optional gRPC listener address. Unset binds no gRPC socket.
    #[serde(default)]
    pub grpc_bind: Option<String>,
    /// Maximum decoded request accepted by the gRPC listener.
    #[serde(default)]
    pub grpc_max_request_bytes: Option<usize>,
    /// Maximum encoded response the gRPC listener will send.
    #[serde(default)]
    pub grpc_max_response_bytes: Option<usize>,
    /// Total seconds one gRPC call may take, including its response.
    #[serde(default)]
    pub grpc_request_timeout_secs: Option<u64>,
    /// Maximum rows one gRPC `Query` returns before it reports truncation.
    #[serde(default)]
    pub grpc_max_rows: Option<usize>,
    /// Directory that server-side `COPY ... TO/FROM 'file'` may use.
    #[serde(default)]
    pub copy_directory: Option<PathBuf>,
    /// Directory that online backups, WAL archives, and the sources of a
    /// restore live in. Requests name an entry inside it, never a path; unset
    /// turns the backup and restore endpoints off.
    #[serde(default)]
    pub backup_root: Option<PathBuf>,
    /// Directory that storage key files for an online key rotation are read
    /// from. Requests name a file inside it; unset turns storage key rotation
    /// off.
    #[serde(default)]
    pub key_root: Option<PathBuf>,
    /// Maximum JSON body accepted by the HTTP query API.
    #[serde(default)]
    pub http_max_body_bytes: Option<usize>,
    /// Maximum JSON response the HTTP query API will send.
    #[serde(default)]
    pub http_max_response_bytes: Option<usize>,
    /// Total seconds one HTTP request may take, including its response.
    #[serde(default)]
    pub http_request_timeout_secs: Option<u64>,
    /// Browser origins allowed to call the HTTP query API.
    #[serde(default)]
    pub http_cors_origins: Vec<String>,
    /// Networks that cluster links may connect to (CIDR). Empty allows any
    /// address except metadata, link-local, and reserved ranges.
    #[serde(default)]
    pub cluster_allowed_cidrs: Vec<String>,
    /// Most Studio browsers that may follow the live fleet stream at once.
    #[serde(default)]
    pub max_fleet_subscribers: Option<usize>,
    /// Most requests the hub proxies to linked clusters at the same time.
    #[serde(default)]
    pub max_cluster_proxy_requests: Option<usize>,
    /// Publish this cluster's telemetry to a fleet hub that cannot dial it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fleet_publish: Option<crate::FleetPublishConfig>,
    /// Target size of one audit segment in bytes.
    #[serde(default)]
    pub audit_segment_bytes: Option<u64>,
    /// Audit retention in seconds. Zero keeps every segment forever.
    #[serde(default)]
    pub audit_retention_secs: Option<u64>,
    /// Sealed audit segments kept regardless of their age.
    #[serde(default)]
    pub audit_min_sealed_segments: Option<usize>,
    /// Seconds between automatic version and chunk collection passes.
    #[serde(default)]
    pub version_gc_interval_secs: Option<u64>,
    /// Time-based version/PITR retention in seconds. Zero disables collection.
    #[serde(default)]
    pub version_retention_secs: Option<u64>,
    /// Seconds between automatic materialized-view refreshes. Unset disables
    /// the scheduler.
    #[serde(default)]
    pub materialized_refresh_interval_secs: Option<u64>,
    /// Seconds between bounded age-based row-to-column migration batches.
    /// Unset disables automatic tiering.
    #[serde(default)]
    pub tiering_interval_secs: Option<u64>,
    /// Age of the latest row write before automatic migration (default 24h).
    #[serde(default)]
    pub hot_cold_threshold_secs: Option<u64>,
    /// Primary-key entries inspected per migration tick (default 128, max 256).
    #[serde(default)]
    pub tiering_batch_rows: Option<usize>,
    /// Whether columnar scans may skip segments from their zone maps.
    #[serde(default)]
    pub columnar_zone_maps: Option<bool>,
    /// Whether columnar scans use chunk predicates and column aggregates.
    #[serde(default)]
    pub columnar_vectorized: Option<bool>,
    /// The most threads that one scan of one statement may use. Zero means
    /// one thread per available core; one makes every scan sequential.
    #[serde(default)]
    pub max_parallelism: Option<usize>,
    /// The byte budget of the logical change stream, in bytes.
    #[serde(default)]
    pub logical_max_bytes: Option<u64>,
    /// The age floor of the logical change stream, in seconds.
    #[serde(default)]
    pub logical_max_age_secs: Option<u64>,
    /// Optional role created with full database privileges when missing.
    ///
    /// This exists for the first start of a new deployment. Remove it from
    /// the file after the roles have been provisioned.
    #[serde(default)]
    pub bootstrap_role: Option<String>,
    /// Replication, when this server is one node of a Raft cluster.
    ///
    /// Absent means the server is a standalone store, which is what every
    /// deployment is until it says otherwise.
    #[serde(default)]
    pub raft: Option<RaftFiles>,
    /// Federated identity providers (JWT, OIDC, SAML, LDAP, Kerberos).
    #[serde(default)]
    pub identity: IdentityConfig,
}

fn default_data_dir() -> PathBuf {
    PathBuf::from("spyd-data")
}

fn default_bind() -> String {
    "127.0.0.1".to_owned()
}

fn default_port() -> u16 {
    5433
}

fn default_wal_interval() -> u64 {
    5
}

impl Default for ServerFileConfig {
    fn default() -> Self {
        ServerFileConfig {
            s3: None,
            kafka_bootstrap: None,
            lifecycle_interval_secs: None,
            pipeline_interval_secs: None,
            transform_interval_secs: None,
            stream_job_interval_secs: None,
            synthetics_interval_secs: None,
            ccr_interval_secs: None,
            alert_eval_interval_secs: None,
            tail_sampling: crate::otlp_ingest::TailSamplingPolicy::default(),
            data_dir: default_data_dir(),
            environment: Environment::default(),
            bind_address: default_bind(),
            port: default_port(),
            metrics_bind: None,
            replica: None,
            otlp_endpoint: None,
            max_connections: None,
            wal_archive_dir: None,
            wal_archive_interval_secs: default_wal_interval(),
            tls: None,
            tenant_quotas: Vec::new(),
            workload_quotas: Vec::new(),
            auth_failure_limit: None,
            auth_failure_window: None,
            http_bind: None,
            pgwire_bind: None,
            grpc_bind: None,
            grpc_max_request_bytes: None,
            grpc_max_response_bytes: None,
            grpc_request_timeout_secs: None,
            grpc_max_rows: None,
            copy_directory: None,
            backup_root: None,
            key_root: None,
            http_max_body_bytes: None,
            http_max_response_bytes: None,
            http_request_timeout_secs: None,
            http_cors_origins: Vec::new(),
            cluster_allowed_cidrs: Vec::new(),
            max_fleet_subscribers: None,
            fleet_publish: None,
            max_cluster_proxy_requests: None,
            audit_segment_bytes: None,
            audit_retention_secs: None,
            audit_min_sealed_segments: None,
            version_gc_interval_secs: None,
            version_retention_secs: None,
            materialized_refresh_interval_secs: None,
            tiering_interval_secs: None,
            hot_cold_threshold_secs: None,
            tiering_batch_rows: None,
            columnar_zone_maps: None,
            columnar_vectorized: None,
            max_parallelism: None,
            logical_max_bytes: None,
            logical_max_age_secs: None,
            idle_suspend_millis: 0,
            idle_sweep_millis: default_sweep_millis(),
            suspend_default_database: false,
            lock_memory: false,
            tokens: Vec::new(),
            scram: Vec::new(),
            bootstrap_role: None,
            raft: None,
            identity: IdentityConfig::default(),
        }
    }
}

impl ServerFileConfig {
    /// Read and validate a JSON configuration file.
    pub fn load(path: &Path) -> SpydResult<ServerFileConfig> {
        let bytes = std::fs::read(path).map_err(|error| {
            SpydError::InvalidArgument(format!("the server configuration cannot be read: {error}"))
        })?;
        let configuration: ServerFileConfig = serde_json::from_slice(&bytes).map_err(|error| {
            SpydError::InvalidArgument(format!(
                "the server configuration is not valid JSON: {error}"
            ))
        })?;
        configuration.validate()?;
        Ok(configuration)
    }

    /// Validate the combinations that the server cannot safely correct.
    pub fn validate(&self) -> SpydResult<()> {
        self.validate_internal(true)
    }

    /// Validate configuration invariants without checking that referenced
    /// filesystem paths (such as mounted TLS certificates) exist on the host
    /// running the check.
    pub fn validate_static(&self) -> SpydResult<()> {
        self.validate_internal(false)
    }

    fn validate_internal(&self, check_files: bool) -> SpydResult<()> {
        if self.tokens.is_empty() && self.scram.is_empty() && !self.identity.has_provider() {
            return Err(SpydError::InvalidArgument(
                "the server configuration has no credentials".to_owned(),
            ));
        }
        if let Some(raft) = &self.raft {
            raft.validate()?;
        }
        if let Some(bytes) = self.audit_segment_bytes
            && bytes < 4096
        {
            return Err(SpydError::InvalidArgument(
                "the audit segment size must be at least 4096 bytes".to_owned(),
            ));
        }
        if let Some(seconds) = self.version_gc_interval_secs
            && seconds == 0
        {
            return Err(SpydError::InvalidArgument(
                "the version GC interval must be positive".to_owned(),
            ));
        }
        if self.tiering_interval_secs == Some(0)
            || self
                .tiering_batch_rows
                .is_some_and(|rows| !(1..=256).contains(&rows))
        {
            return Err(SpydError::InvalidArgument(
                "tiering needs a positive interval and batch_rows in 1..=256".to_owned(),
            ));
        }
        if let Some(seconds) = self.materialized_refresh_interval_secs
            && seconds == 0
        {
            return Err(SpydError::InvalidArgument(
                "the materialized-view refresh interval must be positive".to_owned(),
            ));
        }
        if self.synthetics_interval_secs == Some(0) {
            return Err(SpydError::InvalidArgument(
                "the synthetics interval must be positive".to_owned(),
            ));
        }
        if self.ccr_interval_secs == Some(0) {
            return Err(SpydError::InvalidArgument(
                "the CCR sync interval must be positive".to_owned(),
            ));
        }
        if self.alert_eval_interval_secs == Some(0) {
            return Err(SpydError::InvalidArgument(
                "the alert evaluation interval must be positive".to_owned(),
            ));
        }
        self.tail_sampling.validate()?;
        for identity in &self.scram {
            if identity.user.is_empty() {
                return Err(SpydError::InvalidArgument(
                    "a SCRAM credential has no user".to_owned(),
                ));
            }
        }
        for identity in &self.tokens {
            if identity.token.is_empty() {
                return Err(SpydError::InvalidArgument(
                    "a token credential is empty".to_owned(),
                ));
            }
            if identity.user.is_empty() {
                return Err(SpydError::InvalidArgument(
                    "a token credential has no user".to_owned(),
                ));
            }
        }
        if let Some(tls) = &self.tls {
            if tls.certificate.as_os_str().is_empty() {
                return Err(SpydError::InvalidArgument(
                    "the TLS certificate path cannot be empty".to_owned(),
                ));
            }
            if tls.private_key.as_os_str().is_empty() {
                return Err(SpydError::InvalidArgument(
                    "the TLS private key path cannot be empty".to_owned(),
                ));
            }
            if check_files && !tls.certificate.exists() {
                return Err(SpydError::InvalidArgument(format!(
                    "the TLS certificate does not exist: {}",
                    tls.certificate.display()
                )));
            }
            if check_files && !tls.private_key.exists() {
                return Err(SpydError::InvalidArgument(format!(
                    "the TLS private key does not exist: {}",
                    tls.private_key.display()
                )));
            }
            if tls.mtls && tls.client_ca.is_none() {
                return Err(SpydError::InvalidArgument(
                    "mTLS needs a client CA path".to_owned(),
                ));
            }
            if let Some(ca) = &tls.client_ca
                && check_files
                && !ca.exists()
            {
                return Err(SpydError::InvalidArgument(format!(
                    "the client CA does not exist: {}",
                    ca.display()
                )));
            }
        }
        if let Some(bind) = &self.metrics_bind {
            let address = bind
                .to_socket_addrs()
                .map_err(|error| {
                    SpydError::InvalidArgument(format!("the metrics address is invalid: {error}"))
                })?
                .next()
                .ok_or_else(|| {
                    SpydError::InvalidArgument("the metrics address resolves to nothing".to_owned())
                })?;
            if !address.ip().is_loopback() {
                return Err(SpydError::InvalidArgument(
                    "the metrics endpoint must bind to a loopback address".to_owned(),
                ));
            }
        }
        let loopback = self
            .bind_address
            .parse::<std::net::IpAddr>()
            .map(|address| address.is_loopback())
            .unwrap_or(self.bind_address == "localhost");
        if self.tls.is_none() && !loopback {
            return Err(SpydError::InvalidArgument(
                "plaintext binding is only allowed on a loopback address".to_owned(),
            ));
        }
        if self.environment == Environment::Production && self.tls.is_none() {
            return Err(SpydError::InvalidArgument(
                "a production configuration needs a TLS listener".to_owned(),
            ));
        }
        if let Some(bind) = &self.http_bind {
            let address = bind
                .to_socket_addrs()
                .map_err(|error| {
                    SpydError::InvalidArgument(format!("the HTTP bind address is invalid: {error}"))
                })?
                .next()
                .ok_or_else(|| {
                    SpydError::InvalidArgument(
                        "the HTTP bind address resolves to nothing".to_owned(),
                    )
                })?;
            if !address.ip().is_loopback() && self.tls.is_none() {
                return Err(SpydError::InvalidArgument(
                    "plaintext HTTP is only allowed on a loopback address".to_owned(),
                ));
            }
            if matches!(self.http_max_body_bytes, Some(0)) {
                return Err(SpydError::InvalidArgument(
                    "http_max_body_bytes must be positive".to_owned(),
                ));
            }
            if matches!(self.http_max_response_bytes, Some(0)) {
                return Err(SpydError::InvalidArgument(
                    "http_max_response_bytes must be positive".to_owned(),
                ));
            }
            if let Some(seconds) = self.http_request_timeout_secs
                && !(1..=3600).contains(&seconds)
            {
                return Err(SpydError::InvalidArgument(
                    "http_request_timeout_secs must be between 1 and 3600".to_owned(),
                ));
            }
            for network in &self.cluster_allowed_cidrs {
                crate::outbound_policy::AddressPolicy::parse_cidr(network)
                    .map_err(SpydError::InvalidArgument)?;
            }
            if let Some(publish) = &self.fleet_publish {
                publish.validate().map_err(SpydError::InvalidArgument)?;
            }
            if matches!(self.max_fleet_subscribers, Some(0) | Some(100_001..))
                || matches!(self.max_cluster_proxy_requests, Some(0) | Some(10_001..))
            {
                return Err(SpydError::InvalidArgument(
                    "max_fleet_subscribers must be 1..=100000 and max_cluster_proxy_requests \
                     1..=10000"
                        .to_owned(),
                ));
            }
            for origin in &self.http_cors_origins {
                if origin != "*" {
                    let valid = (origin.starts_with("http://") || origin.starts_with("https://"))
                        && !origin.contains(|character: char| character.is_control())
                        && origin.len() <= 256;
                    if !valid {
                        return Err(SpydError::InvalidArgument(format!(
                            "the CORS origin `{origin}` is not an http(s) origin"
                        )));
                    }
                }
            }
        }
        if let Some(bind) = &self.pgwire_bind {
            let address = bind
                .to_socket_addrs()
                .map_err(|error| {
                    SpydError::InvalidArgument(format!(
                        "the PostgreSQL bind address is invalid: {error}"
                    ))
                })?
                .next()
                .ok_or_else(|| {
                    SpydError::InvalidArgument(
                        "the PostgreSQL bind address resolves to nothing".to_owned(),
                    )
                })?;
            if !address.ip().is_loopback() && self.tls.is_none() {
                return Err(SpydError::InvalidArgument(
                    "plaintext PostgreSQL wire is only allowed on a loopback address".to_owned(),
                ));
            }
        }
        if let Some(bind) = &self.grpc_bind {
            let address = bind
                .to_socket_addrs()
                .map_err(|error| {
                    SpydError::InvalidArgument(format!("the gRPC bind address is invalid: {error}"))
                })?
                .next()
                .ok_or_else(|| {
                    SpydError::InvalidArgument(
                        "the gRPC bind address resolves to nothing".to_owned(),
                    )
                })?;
            if !address.ip().is_loopback() && self.tls.is_none() {
                return Err(SpydError::InvalidArgument(
                    "plaintext gRPC is only allowed on a loopback address".to_owned(),
                ));
            }
            if matches!(self.grpc_max_request_bytes, Some(0)) {
                return Err(SpydError::InvalidArgument(
                    "grpc_max_request_bytes must be positive".to_owned(),
                ));
            }
            if matches!(self.grpc_max_response_bytes, Some(0)) {
                return Err(SpydError::InvalidArgument(
                    "grpc_max_response_bytes must be positive".to_owned(),
                ));
            }
            if matches!(self.grpc_max_rows, Some(0)) {
                return Err(SpydError::InvalidArgument(
                    "grpc_max_rows must be positive".to_owned(),
                ));
            }
            if let Some(seconds) = self.grpc_request_timeout_secs
                && !(1..=3600).contains(&seconds)
            {
                return Err(SpydError::InvalidArgument(
                    "grpc_request_timeout_secs must be between 1 and 3600".to_owned(),
                ));
            }
        }
        if let Some(directory) = &self.copy_directory
            && check_files
            && !directory.is_dir()
        {
            return Err(SpydError::InvalidArgument(format!(
                "the COPY directory is not a directory: {}",
                directory.display()
            )));
        }
        for (label, directory) in [("backup", &self.backup_root), ("key", &self.key_root)] {
            if let Some(directory) = directory
                && check_files
                && !directory.is_dir()
            {
                return Err(SpydError::InvalidArgument(format!(
                    "the {label} root is not a directory: {}",
                    directory.display()
                )));
            }
        }
        crate::config_identity::validate(&self.identity, self.environment, check_files)?;
        self.engine_config().validate()?;
        Ok(())
    }

    /// Build the engine configuration before opening the database.
    pub fn engine_config(&self) -> SpydConfig {
        let mut configuration = SpydConfig {
            environment: self.environment,
            ..SpydConfig::default()
        };
        configuration.storage.data_dir = self.data_dir.clone();
        configuration.storage.lock_memory = self.lock_memory;
        configuration.network.bind_address = self.bind_address.clone();
        configuration.network.port = self.port;
        if let Some(maximum) = self.max_connections {
            configuration.network.max_connections = maximum;
        }
        if let Some(tls) = &self.tls {
            configuration.network.tls_enabled = true;
            configuration.network.tls_cert_path = Some(tls.certificate.display().to_string());
            configuration.network.tls_key_path = Some(tls.private_key.display().to_string());
            configuration.network.mtls_enabled = tls.mtls;
            configuration.network.mtls_ca_path = tls
                .client_ca
                .as_ref()
                .map(|path| path.display().to_string());
        }
        if let Some(bytes) = self.audit_segment_bytes {
            configuration.security.audit_segment_bytes = bytes;
        }
        if let Some(seconds) = self.audit_retention_secs {
            configuration.security.audit_retention = Duration::from_secs(seconds);
        }
        if let Some(segments) = self.audit_min_sealed_segments {
            configuration.security.audit_min_sealed_segments = segments;
        }
        if let Some(seconds) = self.version_gc_interval_secs {
            configuration.transaction.gc_interval = Duration::from_secs(seconds);
        }
        if let Some(seconds) = self.version_retention_secs {
            configuration.transaction.version_retention = Duration::from_secs(seconds);
        }
        if let Some(seconds) = self.hot_cold_threshold_secs {
            configuration.storage.hot_cold_threshold = Duration::from_secs(seconds);
        }
        if let Some(zone_maps) = self.columnar_zone_maps {
            configuration.storage.columnar_zone_maps = zone_maps;
        }
        if let Some(vectorized) = self.columnar_vectorized {
            configuration.storage.columnar_vectorized = vectorized;
        }
        if let Some(parallelism) = self.max_parallelism {
            configuration.execution.max_parallelism =
                parallelism.min(spyd_query::exec::MAX_PARALLEL_WORKERS);
        }
        if let Some(bytes) = self.logical_max_bytes {
            configuration.logical.max_bytes = bytes;
        }
        if let Some(seconds) = self.logical_max_age_secs {
            configuration.logical.max_age = Duration::from_secs(seconds);
        }
        configuration
    }

    /// Build the listener configuration passed to [`crate::Server::start`].
    pub fn server_config(&self) -> ServerConfig {
        ServerConfig {
            bind_address: self.bind_address.clone(),
            port: self.port,
            metrics_bind: self.metrics_bind.clone(),
            replica: self.replica.clone(),
            otlp_endpoint: self.otlp_endpoint.clone(),
            s3: self.s3.clone(),
            kafka_bootstrap: self.kafka_bootstrap.clone(),
            lifecycle_interval_secs: self.lifecycle_interval_secs,
            pipeline_interval_secs: self.pipeline_interval_secs,
            transform_interval_secs: self.transform_interval_secs,
            stream_job_interval_secs: self.stream_job_interval_secs,
            synthetics_interval_secs: self.synthetics_interval_secs,
            ccr_interval_secs: self.ccr_interval_secs,
            alert_eval_interval_secs: self.alert_eval_interval_secs,
            tail_sampling: self.tail_sampling.clone(),
            tenant_quotas: self.tenant_quotas.clone(),
            workload_quotas: self.workload_quotas.clone(),
            auth_failure_limit: self
                .auth_failure_limit
                .unwrap_or_else(|| ServerConfig::default().auth_failure_limit),
            auth_failure_window: self
                .auth_failure_window
                .unwrap_or_else(|| ServerConfig::default().auth_failure_window),
            idle_suspend_millis: self.idle_suspend_millis,
            idle_sweep_millis: self.idle_sweep_millis,
            suspend_default_database: self.suspend_default_database,
            tokens: self.tokens.clone(),
            scram: self.scram.clone(),
            http_bind: self.http_bind.clone(),
            pgwire_bind: self.pgwire_bind.clone(),
            copy_directory: self.copy_directory.clone(),
            backup_root: self.backup_root.clone(),
            key_root: self.key_root.clone(),
            http_max_body_bytes: self
                .http_max_body_bytes
                .unwrap_or_else(|| ServerConfig::default().http_max_body_bytes),
            http_max_response_bytes: self
                .http_max_response_bytes
                .unwrap_or_else(|| ServerConfig::default().http_max_response_bytes),
            http_request_timeout: self
                .http_request_timeout_secs
                .map(Duration::from_secs)
                .unwrap_or_else(|| ServerConfig::default().http_request_timeout),
            http_cors_origins: self.http_cors_origins.clone(),
            cluster_allowed_networks: self
                .cluster_allowed_cidrs
                .iter()
                .filter_map(|network| {
                    crate::outbound_policy::AddressPolicy::parse_cidr(network).ok()
                })
                .collect(),
            max_fleet_subscribers: self.max_fleet_subscribers.unwrap_or(256),
            max_cluster_proxy_requests: self.max_cluster_proxy_requests.unwrap_or(32),
            fleet_publish: self.fleet_publish.clone(),
            grpc_bind: self.grpc_bind.clone(),
            grpc_max_request_bytes: self
                .grpc_max_request_bytes
                .unwrap_or_else(|| ServerConfig::default().grpc_max_request_bytes),
            grpc_max_response_bytes: self
                .grpc_max_response_bytes
                .unwrap_or_else(|| ServerConfig::default().grpc_max_response_bytes),
            grpc_request_timeout: self
                .grpc_request_timeout_secs
                .map(Duration::from_secs)
                .unwrap_or_else(|| ServerConfig::default().grpc_request_timeout),
            grpc_max_rows: self
                .grpc_max_rows
                .unwrap_or_else(|| ServerConfig::default().grpc_max_rows),
            identity: self.identity.clone(),
            ..ServerConfig::default()
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_raft_section_in_the_configuration_starts_replication() {
        // This is what P1-17's remaining gap was: the raft core existed and nothing
        // started it from a deployment's configuration file. A single-voter section
        // is enough to prove the path — the config is read, validated, the TLS
        // material is loaded, the node starts, and the store it is attached to
        // begins committing through the consensus gate.
        use rustls::pki_types::CertificateDer;
        let directory = TempDir::new().unwrap();
        let mut engine_config = spyd_core::config::SpydConfig::default();
        engine_config.storage.data_dir = directory.path().join("data");
        let database = spyd_query::Database::open(&engine_config).unwrap();

        // A CA and one leaf, which is the material a deployment would mount.
        let ca_key = rcgen::KeyPair::generate().unwrap();
        let mut params = rcgen::CertificateParams::new(vec!["spyd-ca".to_owned()]).unwrap();
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca = params.self_signed(&ca_key).unwrap();
        let node_key = rcgen::KeyPair::generate().unwrap();
        let mut leaf = rcgen::CertificateParams::new(vec!["node-1".to_owned()]).unwrap();
        leaf.distinguished_name.push(
            rcgen::DnType::CommonName,
            rcgen::DnValue::Utf8String("node-1".to_owned()),
        );
        let node = leaf.signed_by(&node_key, &ca, &ca_key).unwrap();

        let certificate_path = directory.path().join("node.crt");
        let key_path = directory.path().join("node.key");
        let ca_path = directory.path().join("ca.crt");
        std::fs::write(&certificate_path, node.pem()).unwrap();
        std::fs::write(&key_path, node_key.serialize_pem()).unwrap();
        std::fs::write(&ca_path, ca.pem()).unwrap();
        let pin = {
            use sha2::{Digest, Sha256};
            format!(
                "{:x}",
                Sha256::digest(CertificateDer::from(node.der().to_vec()).as_ref())
            )
        };

        // The digest of the empty store, so the bootstrap image check passes.
        let digest = spyd_raft::state_digest(database.engine()).unwrap();
        let digest: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();

        let section = RaftFiles {
            id: 1,
            cluster_id: "2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a".to_owned(),
            voters: vec![1],
            peer_bind: "127.0.0.1:0".to_owned(),
            peers: Vec::new(),
            certificate: certificate_path,
            private_key: key_path,
            client_ca: ca_path,
            bootstrap_digest: Some(digest),
            request_timeout_millis: 2000,
            tick_millis: 20,
            groups: Vec::new(),
        };
        section.validate().unwrap();
        let mut node = section.start(&database).unwrap();
        node.campaign().unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while std::time::Instant::now() < deadline {
            if node.status().is_leader && database.engine().replication_read_barrier().is_ok() {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert!(
            node.status().is_leader,
            "the configured node leads its own cluster"
        );
        // A write now has to pass the consensus gate, which is what makes the
        // activation real rather than a node beside an independent store.
        database
            .execute("create collection replicated { id: u64 primary }")
            .unwrap();
        database.execute("replicated | insert { id: 1 }").unwrap();
        assert_eq!(
            database.execute("replicated | count").unwrap().rows,
            vec![vec!(spyd_core::types::datum::Value::U64(1))]
        );
        let _ = pin;
        node.shutdown();
    }

    #[test]
    fn three_configured_nodes_form_one_cluster_and_commit_through_a_server_path() {
        // The activation path and the multi-node path were each proved and never
        // joined. This joins them: three data directories, three configurations
        // written the way a deployment writes them, three nodes started through
        // `RaftFiles::start`, and a write that has to reach a quorum of the real
        // sockets before any of them applies it.
        use rustls::pki_types::CertificateDer;
        use std::net::TcpListener;
        use std::sync::Arc;

        let count = 3usize;
        let root = TempDir::new().unwrap();
        // A CA, and one leaf per node with its own name.
        let ca_key = rcgen::KeyPair::generate().unwrap();
        let mut params = rcgen::CertificateParams::new(vec!["spyd-ca".to_owned()]).unwrap();
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca = params.self_signed(&ca_key).unwrap();
        let ca_path = root.path().join("ca.crt");
        std::fs::write(&ca_path, ca.pem()).unwrap();
        let mut leaves = Vec::new();
        for index in 0..count {
            let key = rcgen::KeyPair::generate().unwrap();
            let mut leaf =
                rcgen::CertificateParams::new(vec![format!("node-{}", index + 1)]).unwrap();
            leaf.distinguished_name.push(
                rcgen::DnType::CommonName,
                rcgen::DnValue::Utf8String(format!("node-{}", index + 1)),
            );
            let certificate = leaf.signed_by(&key, &ca, &ca_key).unwrap();
            let certificate_path = root.path().join(format!("node-{}.crt", index + 1));
            let key_path = root.path().join(format!("node-{}.key", index + 1));
            std::fs::write(&certificate_path, certificate.pem()).unwrap();
            std::fs::write(&key_path, key.serialize_pem()).unwrap();
            let pin = {
                use sha2::{Digest, Sha256};
                let der = CertificateDer::from(certificate.der().to_vec());
                format!("{:x}", Sha256::digest(der.as_ref()))
            };
            leaves.push((certificate_path, key_path, pin));
        }

        // Reserve every peer port before any configuration names it, which is how a
        // deployment pins addresses in advance.
        let mut reservations: Vec<Option<TcpListener>> = (0..count)
            .map(|_| Some(TcpListener::bind("127.0.0.1:0").unwrap()))
            .collect();
        let addresses: Vec<String> = reservations
            .iter()
            .map(|listener| listener.as_ref().unwrap().local_addr().unwrap().to_string())
            .collect();

        let cluster_id = "3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b3b".to_owned();
        let mut databases = Vec::new();
        let mut nodes = Vec::new();
        for index in 0..count {
            let data = root.path().join(format!("data-{index}"));
            let mut engine_config = spyd_core::config::SpydConfig::default();
            engine_config.storage.data_dir = data;
            let database = Arc::new(spyd_query::Database::open(&engine_config).unwrap());
            // Every voter is seeded with the same empty image, which the digest
            // says; a node whose store differed would be refused rather than
            // combined.
            let digest: String = spyd_raft::state_digest(database.engine())
                .unwrap()
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect();
            let peers = (0..count)
                .filter(|other| *other != index)
                .map(|other| RaftPeerFiles {
                    id: other as u64 + 1,
                    address: addresses[other].clone(),
                    server_name: format!("node-{}", other + 1),
                    certificate_pin: leaves[other].2.clone(),
                })
                .collect();
            drop(reservations[index].take());
            let section = RaftFiles {
                id: index as u64 + 1,
                cluster_id: cluster_id.clone(),
                voters: (1..=count as u64).collect(),
                peer_bind: addresses[index].clone(),
                peers,
                certificate: leaves[index].0.clone(),
                private_key: leaves[index].1.clone(),
                client_ca: ca_path.clone(),
                bootstrap_digest: Some(digest),
                request_timeout_millis: 3000,
                tick_millis: 20,
                groups: Vec::new(),
            };
            section.validate().unwrap();
            let node = section.start(&database).unwrap();
            databases.push(database);
            nodes.push(node);
        }
        nodes[0].campaign().unwrap();

        // One leader, and every node able to answer a read barrier.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        let mut leader = None;
        while std::time::Instant::now() < deadline {
            for (index, node) in nodes.iter().enumerate() {
                let status = node.status();
                assert!(
                    status.failure.is_none(),
                    "node {} failed: {:?}",
                    status.id,
                    status.failure
                );
                if status.is_leader && databases[index].engine().replication_read_barrier().is_ok()
                {
                    leader = Some(index);
                }
            }
            if leader.is_some() {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        let leader = leader.expect("a leader among three configured nodes");

        // A write on the leader reaches every voter, which is what proves the
        // configurations describe one cluster rather than three.
        databases[leader]
            .execute("create collection replicated { id: u64 primary, note: text }")
            .unwrap();
        databases[leader]
            .execute(r#"replicated | insert { id: 1, note: "one" }"#)
            .unwrap();
        // Every voter applies the row. Reads go through the leader, because a
        // replicated store's read has to prove it is not stale: the follower
        // answers the applied state, but the *gate* refuses a read on a node that
        // cannot prove its view is current, and that refusal is the property this
        // test relies on below.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        let mut applied = vec![false; count];
        while std::time::Instant::now() < deadline {
            for (index, database) in databases.iter().enumerate() {
                // The applied index is what a follower can be asked about without a
                // leadership check: it is the durable state, not a read barrier.
                let index_applied = database
                    .engine()
                    .replica_apply_handle()
                    .unwrap()
                    .applied_index()
                    .unwrap_or(0);
                applied[index] = index_applied > 0;
            }
            if applied.iter().all(|applied| *applied) {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        assert!(
            applied.iter().all(|applied| *applied),
            "every node applied the replicated entry: {applied:?}"
        );
        assert_eq!(
            databases[leader]
                .execute("replicated | count")
                .unwrap()
                .rows,
            vec![vec![spyd_core::types::datum::Value::U64(1)]],
            "the leader holds the row"
        );

        // A follower's *state* holds the row even though a read through the gate is
        // refused: the row is in the store, which is what replication means.
        let follower = (leader + 1) % count;
        let image = databases[follower]
            .engine()
            .replica_apply_handle()
            .unwrap()
            .application_image()
            .unwrap();
        assert!(
            !image.is_empty(),
            "the follower's applied state is not empty"
        );
        let refused = databases[follower].execute("replicated | count");
        assert!(
            refused.is_err(),
            "a node that cannot prove its view is current refuses the read rather than \
         answering a stale one"
        );
        assert!(
            refused.unwrap_err().to_string().contains("leader"),
            "the refusal says the node is not the leader, which is what a client retries around"
        );

        for node in &mut nodes {
            node.shutdown();
        }
    }

    #[test]
    fn a_raft_section_that_cannot_work_is_refused_before_anything_is_attached() {
        let mut section = RaftFiles {
            id: 1,
            cluster_id: "2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a".to_owned(),
            voters: vec![1, 2, 3],
            peer_bind: "127.0.0.1:0".to_owned(),
            peers: Vec::new(),
            certificate: "/nonexistent/cert".into(),
            private_key: "/nonexistent/key".into(),
            client_ca: "/nonexistent/ca".into(),
            bootstrap_digest: None,
            request_timeout_millis: 2000,
            tick_millis: 20,
            groups: Vec::new(),
        };
        // Three voters and no peers: the count cannot add up.
        let error = section.validate().unwrap_err();
        assert!(error.to_string().contains("peers"), "{error}");
        // This node must be a voter.
        section.voters = vec![2, 3];
        let error = section.validate().unwrap_err();
        assert!(error.to_string().contains("this node"), "{error}");
        // A cluster identifier must be sixteen bytes of hexadecimal.
        section.voters = vec![1];
        section.cluster_id = "not-hex".to_owned();
        let error = section.validate().unwrap_err();
        assert!(error.to_string().contains("hexadecimal"), "{error}");
        // And a peer's pin must be a SHA-256.
        section.cluster_id = "2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a2a".to_owned();
        section.voters = vec![1, 2];
        section.peers = vec![RaftPeerFiles {
            id: 2,
            address: "127.0.0.1:7002".to_owned(),
            server_name: "node-2".to_owned(),
            certificate_pin: "zz".to_owned(),
        }];
        let error = section.validate().unwrap_err();
        assert!(error.to_string().contains("pin"), "{error}");
    }

    use super::*;
    use tempfile::TempDir;

    fn identity() -> ClientIdentity {
        ClientIdentity {
            token: "token".to_owned(),
            user: "user".to_owned(),
            roles: vec!["reader".to_owned()],
            tenant: None,
            attributes: Default::default(),
        }
    }

    #[test]
    fn a_plaintext_remote_binding_is_refused() {
        let mut configuration = ServerFileConfig {
            bind_address: "0.0.0.0".to_owned(),
            tokens: vec![identity()],
            ..ServerFileConfig::default()
        };
        assert!(configuration.validate().is_err());
        configuration.bind_address = "127.0.0.1".to_owned();
        configuration.validate().unwrap();
    }

    #[test]
    fn a_configuration_round_trips_through_json() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("server.json");
        let configuration = ServerFileConfig {
            data_dir: directory.path().join("data"),
            metrics_bind: Some("127.0.0.1:0".to_owned()),
            tokens: vec![identity()],
            workload_quotas: vec![WorkloadQuota {
                workload: "analytics".to_owned(),
                max_connections: 3,
                max_active_queries: 2,
                max_query_memory: 0,
                max_query_time_millis: 0,
                max_result_rows: 0,
            }],
            ..ServerFileConfig::default()
        };
        std::fs::write(&path, serde_json::to_vec(&configuration).unwrap()).unwrap();
        let loaded = ServerFileConfig::load(&path).unwrap();
        assert_eq!(loaded.port, 5433);
        assert_eq!(loaded.tokens[0].user, "user");
        assert_eq!(loaded.workload_quotas, configuration.workload_quotas);
        assert_eq!(loaded.server_config().metrics_bind, loaded.metrics_bind);
    }

    #[test]
    fn a_replica_section_reaches_the_server_as_a_replica_role() {
        // The routing only matters if a deployment can switch it on, so this
        // reads a real file rather than building the struct in memory.
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("server.json");
        let document = serde_json::json!({
            "bind_address": "127.0.0.1",
            "port": 5433,
            "tokens": [{ "token": "a-token-long-enough", "user": "tester" }],
            "replica": { "primary": "10.0.0.1:5433" }
        });
        std::fs::write(&path, serde_json::to_vec(&document).unwrap()).unwrap();
        let loaded = ServerFileConfig::load(&path).unwrap();
        let replica = loaded
            .server_config()
            .replica
            .expect("the replica section was dropped");
        assert_eq!(replica.primary, "10.0.0.1:5433");
        assert!(replica.role().is_replica());
        assert!(!replica.role().accepts_writes());
    }

    #[test]
    fn a_configuration_without_a_replica_section_is_a_standalone_server() {
        let directory = TempDir::new().unwrap();
        let path = directory.path().join("server.json");
        std::fs::write(
            &path,
            serde_json::to_vec(&serde_json::json!({
                "bind_address": "127.0.0.1",
                "port": 5433,
                "tokens": [{ "token": "a-token-long-enough", "user": "tester" }]
            }))
            .unwrap(),
        )
        .unwrap();
        let loaded = ServerFileConfig::load(&path).unwrap();
        assert!(
            loaded.server_config().replica.is_none(),
            "a configuration with no replica section became a replica"
        );
    }

    #[test]
    fn the_engine_receives_the_environment_from_the_file() {
        let configuration = ServerFileConfig {
            environment: Environment::Production,
            ..ServerFileConfig::default()
        };
        assert_eq!(
            configuration.engine_config().environment,
            Environment::Production
        );
    }

    #[test]
    fn a_production_configuration_without_tls_is_refused() {
        let configuration = ServerFileConfig {
            environment: Environment::Production,
            tokens: vec![identity()],
            ..ServerFileConfig::default()
        };
        let error = configuration.validate().unwrap_err();
        assert!(error.to_string().contains("TLS"), "{error}");
    }

    #[test]
    fn an_http_bind_off_loopback_needs_tls() {
        let mut configuration = ServerFileConfig {
            tokens: vec![identity()],
            http_bind: Some("0.0.0.0:8080".to_owned()),
            ..ServerFileConfig::default()
        };
        let error = configuration.validate().unwrap_err();
        assert!(error.to_string().contains("loopback"), "{error}");
        configuration.http_bind = Some("127.0.0.1:8080".to_owned());
        configuration.validate().unwrap();
    }

    #[test]
    fn the_http_settings_reach_the_listener() {
        let configuration = ServerFileConfig {
            tokens: vec![identity()],
            http_bind: Some("127.0.0.1:8080".to_owned()),
            http_max_body_bytes: Some(4096),
            http_max_response_bytes: Some(8192),
            http_request_timeout_secs: Some(5),
            http_cors_origins: vec!["https://app.example".to_owned()],
            ..ServerFileConfig::default()
        };
        let server = configuration.server_config();
        assert_eq!(server.http_bind.as_deref(), Some("127.0.0.1:8080"));
        assert_eq!(server.http_max_body_bytes, 4096);
        assert_eq!(server.http_max_response_bytes, 8192);
        assert_eq!(server.http_request_timeout, Duration::from_secs(5));
        assert_eq!(server.http_cors_origins, vec!["https://app.example"]);
    }

    #[test]
    fn an_invalid_http_limit_or_origin_is_refused() {
        let mut configuration = ServerFileConfig {
            tokens: vec![identity()],
            http_bind: Some("127.0.0.1:8080".to_owned()),
            ..ServerFileConfig::default()
        };
        configuration.http_max_body_bytes = Some(0);
        assert!(configuration.validate().is_err());
        configuration.http_max_body_bytes = None;
        configuration.http_max_response_bytes = Some(0);
        assert!(configuration.validate().is_err());
        configuration.http_max_response_bytes = None;
        configuration.http_request_timeout_secs = Some(0);
        assert!(configuration.validate().is_err());
        configuration.http_request_timeout_secs = Some(3601);
        assert!(configuration.validate().is_err());
        configuration.http_request_timeout_secs = Some(30);
        configuration.http_cors_origins = vec!["not an origin".to_owned()];
        assert!(configuration.validate().is_err());
        configuration.http_cors_origins = vec!["*".to_owned()];
        configuration.validate().unwrap();
    }

    #[test]
    fn the_postgresql_binding_reaches_the_listener() {
        let configuration = ServerFileConfig {
            tokens: vec![identity()],
            pgwire_bind: Some("127.0.0.1:5432".to_owned()),
            copy_directory: Some(PathBuf::from(".")),
            ..ServerFileConfig::default()
        };
        let server = configuration.server_config();
        assert_eq!(server.pgwire_bind.as_deref(), Some("127.0.0.1:5432"));
        assert_eq!(server.copy_directory, Some(PathBuf::from(".")));
    }

    #[test]
    fn the_grpc_settings_reach_the_listener() {
        let configuration = ServerFileConfig {
            tokens: vec![identity()],
            grpc_bind: Some("127.0.0.1:9090".to_owned()),
            grpc_max_request_bytes: Some(4096),
            grpc_max_response_bytes: Some(8192),
            grpc_request_timeout_secs: Some(5),
            grpc_max_rows: Some(100),
            ..ServerFileConfig::default()
        };
        let server = configuration.server_config();
        assert_eq!(server.grpc_bind.as_deref(), Some("127.0.0.1:9090"));
        assert_eq!(server.grpc_max_request_bytes, 4096);
        assert_eq!(server.grpc_max_response_bytes, 8192);
        assert_eq!(server.grpc_request_timeout, Duration::from_secs(5));
        assert_eq!(server.grpc_max_rows, 100);
    }

    #[test]
    fn a_configuration_without_grpc_bind_binds_no_grpc_listener() {
        let server = ServerFileConfig {
            tokens: vec![identity()],
            ..ServerFileConfig::default()
        }
        .server_config();
        assert!(server.grpc_bind.is_none());
    }

    #[test]
    fn a_grpc_bind_off_loopback_needs_tls() {
        let mut configuration = ServerFileConfig {
            tokens: vec![identity()],
            grpc_bind: Some("0.0.0.0:9090".to_owned()),
            ..ServerFileConfig::default()
        };
        let error = configuration.validate().unwrap_err();
        assert!(error.to_string().contains("loopback"), "{error}");
        configuration.grpc_bind = Some("127.0.0.1:9090".to_owned());
        configuration.validate().unwrap();
    }

    #[test]
    fn an_invalid_grpc_limit_or_timeout_is_refused() {
        let mut configuration = ServerFileConfig {
            tokens: vec![identity()],
            grpc_bind: Some("127.0.0.1:9090".to_owned()),
            ..ServerFileConfig::default()
        };
        configuration.grpc_max_request_bytes = Some(0);
        assert!(configuration.validate().is_err());
        configuration.grpc_max_request_bytes = None;
        configuration.grpc_max_response_bytes = Some(0);
        assert!(configuration.validate().is_err());
        configuration.grpc_max_response_bytes = None;
        configuration.grpc_max_rows = Some(0);
        assert!(configuration.validate().is_err());
        configuration.grpc_max_rows = None;
        configuration.grpc_request_timeout_secs = Some(0);
        assert!(configuration.validate().is_err());
        configuration.grpc_request_timeout_secs = Some(3601);
        assert!(configuration.validate().is_err());
        configuration.grpc_request_timeout_secs = Some(30);
        configuration.validate().unwrap();
    }

    #[test]
    fn a_copy_directory_that_is_not_a_directory_is_refused() {
        let directory = TempDir::new().unwrap();
        let file = directory.path().join("copy");
        std::fs::write(&file, b"not a directory").unwrap();
        let configuration = ServerFileConfig {
            tokens: vec![identity()],
            copy_directory: Some(file),
            ..ServerFileConfig::default()
        };
        assert!(configuration.validate().is_err());
    }

    #[test]
    fn the_audit_settings_reach_the_engine() {
        let configuration = ServerFileConfig {
            audit_segment_bytes: Some(8192),
            audit_retention_secs: Some(3600),
            audit_min_sealed_segments: Some(2),
            ..ServerFileConfig::default()
        };
        let engine = configuration.engine_config();
        assert_eq!(engine.security.audit_segment_bytes, 8192);
        assert_eq!(engine.security.audit_retention, Duration::from_secs(3600));
        assert_eq!(engine.security.audit_min_sealed_segments, 2);
    }

    #[test]
    fn tiering_settings_validate_bounds_and_reach_the_engine() {
        let mut configuration = ServerFileConfig {
            tokens: vec![identity()],
            tiering_interval_secs: Some(10),
            tiering_batch_rows: Some(64),
            hot_cold_threshold_secs: Some(3600),
            ..ServerFileConfig::default()
        };
        configuration.validate().unwrap();
        assert_eq!(
            configuration.engine_config().storage.hot_cold_threshold,
            Duration::from_secs(3600)
        );
        configuration.tiering_interval_secs = Some(0);
        assert!(configuration.validate().is_err());
        configuration.tiering_interval_secs = Some(10);
        for rows in [0, 257] {
            configuration.tiering_batch_rows = Some(rows);
            assert!(configuration.validate().is_err());
        }
    }

    #[test]
    fn the_version_gc_settings_reach_the_engine() {
        let configuration = ServerFileConfig {
            version_gc_interval_secs: Some(60),
            version_retention_secs: Some(3600),
            ..ServerFileConfig::default()
        };
        let engine = configuration.engine_config();
        assert_eq!(engine.transaction.gc_interval, Duration::from_secs(60));
        assert_eq!(
            engine.transaction.version_retention,
            Duration::from_secs(3600)
        );
    }

    #[test]
    fn the_columnar_acceleration_settings_reach_the_engine() {
        let configuration = ServerFileConfig {
            columnar_zone_maps: Some(false),
            columnar_vectorized: Some(true),
            ..ServerFileConfig::default()
        };
        let engine = configuration.engine_config();
        assert!(!engine.storage.columnar_zone_maps);
        assert!(engine.storage.columnar_vectorized);
    }

    #[test]
    fn a_zero_version_gc_interval_is_refused() {
        let mut configuration = ServerFileConfig {
            tokens: vec![identity()],
            version_gc_interval_secs: Some(0),
            ..ServerFileConfig::default()
        };
        assert!(configuration.validate().is_err());
        configuration.version_gc_interval_secs = Some(1);
        configuration.validate().unwrap();
    }

    #[test]
    fn an_audit_segment_below_the_floor_is_refused() {
        let mut configuration = ServerFileConfig {
            tokens: vec![identity()],
            audit_segment_bytes: Some(4095),
            ..ServerFileConfig::default()
        };
        assert!(configuration.validate().is_err());
        configuration.audit_segment_bytes = Some(4096);
        configuration.validate().unwrap();
        configuration.audit_segment_bytes = Some(0);
        assert!(configuration.validate().is_err());
    }
}
