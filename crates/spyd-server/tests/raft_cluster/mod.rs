//! Real multi-server Raft clusters for integration tests.
//!
//! Each node is a full server process image in this test process: its own data
//! directory, its own mutual-TLS peer transport with pinned certificates, the
//! main database plus any configured group databases started through
//! [`RaftFiles::start_replication`] (the production path), and an HTTP
//! listener. Stopping a node stops its server and every one of its Raft
//! groups, which is what a crashed machine looks like to its peers.

#![allow(dead_code)]

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use rustls::pki_types::CertificateDer;
use serde_json::{Value as JsonValue, json};
use spyd_core::config::{NetworkConfig, SpydConfig};
use spyd_query::Database;
use spyd_server::{
    ClientIdentity, Databases, RaftFiles, RaftGroupFiles, RaftPeerFiles, ReplicationCluster,
    Server, ServerConfig, ServerHandle,
};
use tempfile::TempDir;

/// The admin token every node accepts.
pub const ADMIN: &str = "cluster-admin-token";

/// One group database to replicate, with its voters (node numbers from 1).
#[derive(Clone)]
pub struct GroupSpec {
    pub database: String,
    pub group_id: u64,
    pub voters: Vec<u64>,
}

/// One running node.
pub struct RaftNode {
    pub id: u64,
    pub http: SocketAddr,
    pub database: Arc<Database>,
    pub cluster: Arc<ReplicationCluster>,
    pub server: Option<ServerHandle>,
}

impl RaftNode {
    /// Stop the server and every Raft group of this node.
    pub fn stop(&mut self) {
        if let Some(server) = self.server.take() {
            server.shutdown();
        }
        self.cluster.shutdown();
    }

    /// This node's database for `group_id` (0 is the main database).
    pub fn group_database(&self, group_id: u64) -> Arc<Database> {
        if group_id == 0 {
            return Arc::clone(&self.database);
        }
        let name = self
            .cluster
            .reports()
            .into_iter()
            .find(|report| report.group_id == group_id)
            .and_then(|report| report.database)
            .unwrap_or_else(|| panic!("node {} is not in group {group_id}", self.id));
        self.cluster
            .group_databases()
            .into_iter()
            .find(|(database, _)| *database == name)
            .map(|(_, database)| database)
            .unwrap()
    }

    /// Whether this node leads `group_id`.
    pub fn leads(&self, group_id: u64) -> bool {
        self.server.is_some()
            && self
                .cluster
                .reports()
                .iter()
                .any(|report| report.group_id == group_id && report.is_leader)
    }
}

/// A set of nodes forming one Raft cluster (group 0) and its groups.
pub struct RaftTestCluster {
    pub nodes: Vec<RaftNode>,
    _root: TempDir,
}

impl RaftTestCluster {
    /// Start `count` nodes with the given group databases and server tuning.
    pub fn start(count: usize, groups: &[GroupSpec], tune: impl Fn(&mut ServerConfig)) -> Self {
        let root = TempDir::new().unwrap();
        let ca_key = rcgen::KeyPair::generate().unwrap();
        let mut params = rcgen::CertificateParams::new(vec!["spyd-ca".to_owned()]).unwrap();
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca = params.self_signed(&ca_key).unwrap();
        let ca_path = root.path().join("ca.crt");
        std::fs::write(&ca_path, ca.pem()).unwrap();
        let mut leaves: Vec<(PathBuf, PathBuf, String)> = Vec::new();
        for index in 0..count {
            let key = rcgen::KeyPair::generate().unwrap();
            let name = format!("node-{}", index + 1);
            let mut leaf = rcgen::CertificateParams::new(vec![name.clone()]).unwrap();
            leaf.distinguished_name.push(
                rcgen::DnType::CommonName,
                rcgen::DnValue::Utf8String(name.clone()),
            );
            let certificate = leaf.signed_by(&key, &ca, &ca_key).unwrap();
            let certificate_path = root.path().join(format!("{name}.crt"));
            let key_path = root.path().join(format!("{name}.key"));
            std::fs::write(&certificate_path, certificate.pem()).unwrap();
            std::fs::write(&key_path, key.serialize_pem()).unwrap();
            let pin = {
                use sha2::{Digest, Sha256};
                let der = CertificateDer::from(certificate.der().to_vec());
                format!("{:x}", Sha256::digest(der.as_ref()))
            };
            leaves.push((certificate_path, key_path, pin));
        }
        let mut reservations: Vec<Option<TcpListener>> = (0..count)
            .map(|_| Some(TcpListener::bind("127.0.0.1:0").unwrap()))
            .collect();
        let addresses: Vec<String> = reservations
            .iter()
            .map(|listener| listener.as_ref().unwrap().local_addr().unwrap().to_string())
            .collect();

        let mut nodes = Vec::new();
        for index in 0..count {
            let id = index as u64 + 1;
            let data = root.path().join(format!("data-{id}"));
            let engine = engine_config(&data);
            let database = Arc::new(Database::open(&engine).unwrap());
            let main_digest = digest(&database);
            let mut group_files = Vec::new();
            let mut opened = Vec::new();
            for group in groups {
                let group_engine = engine_config(&data.join("groups").join(&group.database));
                let group_database = Arc::new(Database::open(&group_engine).unwrap());
                group_files.push(RaftGroupFiles {
                    database: group.database.clone(),
                    group_id: group.group_id,
                    voters: group.voters.clone(),
                    bootstrap_digest: Some(digest(&group_database)),
                });
                if group.voters.contains(&id) {
                    opened.push((group.database.clone(), group_database));
                }
            }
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
                id,
                cluster_id: "4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c4c".to_owned(),
                voters: (1..=count as u64).collect(),
                peer_bind: addresses[index].clone(),
                peers,
                certificate: leaves[index].0.clone(),
                private_key: leaves[index].1.clone(),
                client_ca: ca_path.clone(),
                bootstrap_digest: Some(main_digest),
                request_timeout_millis: 3000,
                tick_millis: 20,
                groups: group_files,
            };
            let cluster = Arc::new(section.start_replication(&database, &opened).unwrap());
            let mut registry = Databases::new("spyddb", Arc::clone(&database));
            for (name, group_database) in cluster.group_databases() {
                registry = registry.with(name, group_database);
            }
            let mut config = ServerConfig {
                http_bind: Some("127.0.0.1:0".to_owned()),
                tokens: vec![ClientIdentity {
                    token: ADMIN.to_owned(),
                    user: "admin".to_owned(),
                    roles: vec!["admin".to_owned()],
                    tenant: None,
                    attributes: Default::default(),
                }],
                ..ServerConfig::default()
            };
            tune(&mut config);
            let server = Server::start_with_databases(registry, engine, config).unwrap();
            server.attach_replication(Arc::clone(&cluster));
            let http = server.http_address().unwrap();
            nodes.push(RaftNode {
                id,
                http,
                database,
                cluster,
                server: Some(server),
            });
        }
        RaftTestCluster { nodes, _root: root }
    }

    /// Elect `node` (1-based) in `group_id`, wait until it serves writes, and
    /// seed the group's admin role through it, as a replicated write.
    ///
    /// A group may elect a leader by itself before this runs. A campaign
    /// cannot unseat a leader that holds its lease, so leadership is then
    /// handed over by the current leader, as an operator would.
    pub fn elect(&self, group_id: u64, node: u64) {
        let target = &self.nodes[(node - 1) as usize];
        let database = target.group_database(group_id);
        let mut last_attempt: Option<Instant> = None;
        until(&format!("node {node} leads group {group_id}"), || {
            if target.leads(group_id) {
                return database.engine().replication_read_barrier().is_ok();
            }
            if last_attempt.is_some_and(|at| at.elapsed() < Duration::from_millis(500)) {
                return false;
            }
            last_attempt = Some(Instant::now());
            let _ = match self.leader(group_id) {
                Some(current) => self
                    .node(current)
                    .cluster
                    .transfer_leadership(group_id, node),
                None => target.cluster.campaign(group_id),
            };
            false
        });
        seed(&database);
    }

    /// The node (1-based) currently leading `group_id`, among running nodes.
    pub fn leader(&self, group_id: u64) -> Option<u64> {
        self.nodes
            .iter()
            .find(|node| node.leads(group_id))
            .map(|node| node.id)
    }

    /// Wait until some running node leads `group_id`, and answer it.
    pub fn await_leader(&self, group_id: u64) -> u64 {
        let mut found = None;
        until(&format!("a leader for group {group_id}"), || {
            found = self.leader(group_id);
            found.is_some()
        });
        found.unwrap()
    }

    pub fn node(&self, id: u64) -> &RaftNode {
        &self.nodes[(id - 1) as usize]
    }

    pub fn node_mut(&mut self, id: u64) -> &mut RaftNode {
        &mut self.nodes[(id - 1) as usize]
    }
}

impl Drop for RaftTestCluster {
    fn drop(&mut self) {
        for node in &mut self.nodes {
            node.stop();
        }
    }
}

fn engine_config(directory: &std::path::Path) -> SpydConfig {
    let mut config = SpydConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.network = NetworkConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        max_connections: 64,
        ..NetworkConfig::default()
    };
    config
}

/// The admin role, created once through the group leader.
fn seed(database: &Database) {
    if database.catalog().security().roles.contains_key("admin") {
        return;
    }
    database
        .execute("create role admin { grant all on database(*) grant all on system(*) }")
        .unwrap();
}

fn digest(database: &Database) -> String {
    spyd_raft::state_digest(database.engine())
        .unwrap()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// Wait for `condition`, failing the test after twenty seconds.
pub fn until(label: &str, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        if condition() {
            return;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    panic!("timed out waiting for {label}");
}

/// An HTTP answer.
pub struct Reply {
    pub status: u16,
    pub body: Vec<u8>,
}

impl Reply {
    pub fn json(&self) -> JsonValue {
        serde_json::from_slice(&self.body).unwrap_or_else(|error| {
            panic!(
                "status {} is not JSON ({error}): {}",
                self.status,
                String::from_utf8_lossy(&self.body)
            )
        })
    }
}

/// One HTTP request, optionally against a named database.
pub fn request(
    address: SocketAddr,
    method: &str,
    path: &str,
    database: Option<&str>,
    body: Option<&JsonValue>,
) -> Reply {
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    let payload = body
        .map(|value| serde_json::to_vec(value).unwrap())
        .unwrap_or_default();
    let mut head = format!(
        "{method} {path} HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\nAuthorization: Bearer {ADMIN}\r\n"
    );
    if let Some(name) = database {
        head.push_str(&format!("x-spyd-database: {name}\r\n"));
    }
    if body.is_some() {
        head.push_str("Content-Type: application/json\r\n");
        head.push_str(&format!("Content-Length: {}\r\n", payload.len()));
    }
    head.push_str("\r\n");
    stream.write_all(head.as_bytes()).unwrap();
    stream.write_all(&payload).unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap();
    let split = raw
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .unwrap();
    let status = String::from_utf8_lossy(&raw[..split])
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    Reply {
        status,
        body: raw[split + 4..].to_vec(),
    }
}

/// Run one statement over HTTP against `database` (the main one when `None`).
pub fn sql(address: SocketAddr, database: Option<&str>, statement: &str) -> Reply {
    request(
        address,
        "POST",
        "/v1/query",
        database,
        Some(&json!({ "sql": statement })),
    )
}
