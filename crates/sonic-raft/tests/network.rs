//! Real TCP/mTLS transport tests, including durable consensus and hostile peers.
use protobuf::Message;
use rcgen::{Certificate, CertificateParams, KeyPair};
use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};
use sha2::{Digest, Sha256};
use sonic_core::config::SonicConfig;
use sonic_raft::network::{NetworkConfig, NetworkTransport, Peer, TlsIdentity, certificate_pin};
use sonic_raft::{Envelope, MessageType, Node, NodeConfig, RaftMessage, Transport};
use sonic_storage::StorageEngine;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tempfile::TempDir;

struct Identity {
    cert: Certificate,
    key: KeyPair,
}
struct Certificates {
    ca: Certificate,
    ca_key: KeyPair,
    nodes: Vec<Identity>,
}
impl Certificates {
    fn new() -> Self {
        let ca_key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(vec!["raft-ca".into()]).unwrap();
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca = params.self_signed(&ca_key).unwrap();
        let mut result = Self {
            ca,
            ca_key,
            nodes: vec![],
        };
        for _ in 0..4 {
            result.nodes.push(result.issue());
        }
        result
    }
    fn issue(&self) -> Identity {
        let key = KeyPair::generate().unwrap();
        let cert = CertificateParams::new(vec!["localhost".into()])
            .unwrap()
            .signed_by(&key, &self.ca, &self.ca_key)
            .unwrap();
        Identity { cert, key }
    }
    fn roots(&self) -> rustls::RootCertStore {
        let mut roots = rustls::RootCertStore::empty();
        roots.add(self.ca.der().clone()).unwrap();
        roots
    }
    fn identity(&self, id: usize) -> TlsIdentity {
        TlsIdentity {
            certificates: vec![self.nodes[id].cert.der().clone()],
            key: private_key(&self.nodes[id].key),
            roots: self.roots(),
        }
    }
    fn client(&self, identity: Option<usize>) -> Arc<rustls::ClientConfig> {
        let builder = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(self.roots());
        let mut config = if let Some(id) = identity {
            builder
                .with_client_auth_cert(
                    vec![self.nodes[id].cert.der().clone()],
                    private_key(&self.nodes[id].key),
                )
                .unwrap()
        } else {
            builder.with_no_client_auth()
        };
        config.alpn_protocols = vec![b"sonicdb-raft/1".to_vec()];
        Arc::new(config)
    }
    fn peer(&self, index: usize, address: SocketAddr) -> Peer {
        Peer {
            id: index as u64 + 1,
            address,
            server_name: "localhost".into(),
            certificate_pin: certificate_pin(self.nodes[index].cert.der()),
        }
    }
}
fn private_key(key: &KeyPair) -> PrivateKeyDer<'static> {
    PrivatePkcs8KeyDer::from(key.serialize_der()).into()
}
fn until(label: &str, mut f: impl FnMut() -> bool) {
    let end = Instant::now() + Duration::from_secs(12);
    while Instant::now() < end {
        if f() {
            return;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    panic!("timed out: {label}");
}
fn engine(dir: &TempDir) -> StorageEngine {
    let mut config = SonicConfig::default();
    config.storage.data_dir = dir.path().to_owned();
    config.buffer_pool.pool_size_pages = 128;
    config.memtable.max_size_bytes = 256 * 1024;
    StorageEngine::open(&config).unwrap()
}
fn node_config(id: u64) -> NodeConfig {
    let mut config = NodeConfig::new(id, [51; 16], vec![1, 2, 3]);
    config.tick = Duration::from_millis(30);
    config.election_ticks = 10;
    config.request_timeout = Duration::from_secs(2);
    config
}
/// The cluster identity a peer message carries.
///
/// The voter list is *not* part of it. Membership is a raft decision carried in
/// the log, so a cluster that adds or removes a voter is still the same
/// cluster: folding the list into the identity would make every membership
/// change reject every peer that had not seen it yet.
fn configuration() -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update([51; 16]);
    digest.update(Sha256::digest([]));
    digest.finalize().into()
}
fn heartbeat(from: u64, to: u64) -> Envelope {
    let mut message = RaftMessage {
        from,
        to,
        ..Default::default()
    };
    message.set_msg_type(MessageType::MsgHeartbeat);
    Envelope {
        configuration: configuration(),
        message,
    }
}
fn wire(envelope: &Envelope) -> Vec<u8> {
    let payload = envelope.message.write_to_bytes().unwrap();
    let mut bytes = b"SDBRAFT1".to_vec();
    bytes.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    bytes.extend_from_slice(&envelope.message.from.to_be_bytes());
    bytes.extend_from_slice(&envelope.message.to.to_be_bytes());
    bytes.extend_from_slice(&envelope.configuration);
    bytes.extend_from_slice(&payload);
    bytes
}
fn connect(
    address: SocketAddr,
    config: Arc<rustls::ClientConfig>,
) -> rustls::StreamOwned<rustls::ClientConnection, TcpStream> {
    let socket = TcpStream::connect(address).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    socket
        .set_write_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let session =
        rustls::ClientConnection::new(config, ServerName::try_from("localhost").unwrap()).unwrap();
    rustls::StreamOwned::new(session, socket)
}

#[test]
fn mtls_cluster_commits_fails_over_and_catches_up_restarted_transport() {
    let certificates = Certificates::new();
    // Reserve all endpoints before constructing the immutable peer sets.
    let mut reservations: Vec<_> = (0..3)
        .map(|_| Some(TcpListener::bind("127.0.0.1:0").unwrap()))
        .collect();
    let addresses: Vec<_> = reservations
        .iter()
        .map(|s| s.as_ref().unwrap().local_addr().unwrap())
        .collect();
    let dirs: Vec<_> = (0..3).map(|_| TempDir::new().unwrap()).collect();
    let mut stores: Vec<_> = dirs.iter().map(engine).collect();
    let mut networks = Vec::new();
    let mut nodes = Vec::new();
    for i in 0..3 {
        drop(reservations[i].take());
        let peers = (0..3)
            .filter(|j| *j != i)
            .map(|j| certificates.peer(j, addresses[j]))
            .collect();
        let network = Arc::new(
            NetworkTransport::bind(
                NetworkConfig::new(i as u64 + 1, addresses[i], peers),
                certificates.identity(i),
            )
            .unwrap(),
        );
        let node = Node::start(node_config(i as u64 + 1), &mut stores[i], network.clone()).unwrap();
        network.attach(node.mailbox()).unwrap();
        networks.push(network);
        nodes.push(node);
    }
    nodes[0].campaign().unwrap();
    let leader = || nodes.iter().position(|n| n.status().is_leader);
    until("network election", || leader().is_some());
    let old = leader().unwrap();
    stores[old].put(b"before", b"durable").unwrap();
    until("all replicas applied", || {
        stores
            .iter()
            .all(|s| s.get(b"before").unwrap() == Some(b"durable".to_vec()))
    });
    networks[old].shutdown();
    let mut next = None;
    until("network failover", || {
        next = nodes
            .iter()
            .enumerate()
            .find(|(i, n)| *i != old && n.status().is_leader)
            .map(|(i, _)| i);
        next.is_some()
    });
    let next = next.unwrap();
    stores[next].put(b"after", b"failover").unwrap();
    assert!(stores[old].put(b"stale", b"refused").is_err());
    // Reopen both durable node and transport on the same pinned endpoint.
    let peers = (0..3)
        .filter(|j| *j != old)
        .map(|j| certificates.peer(j, addresses[j]))
        .collect();
    let network = Arc::new(
        NetworkTransport::bind(
            NetworkConfig::new(old as u64 + 1, addresses[old], peers),
            certificates.identity(old),
        )
        .unwrap(),
    );
    // Stop the old node before a fresh storage handle is opened.
    nodes[old].shutdown();
    drop(stores.remove(old));
    stores.insert(old, engine(&dirs[old]));
    let node = Node::start(
        node_config(old as u64 + 1),
        &mut stores[old],
        network.clone(),
    )
    .unwrap();
    network.attach(node.mailbox()).unwrap();
    nodes[old] = node;
    networks[old] = network;
    until("restarted replica caught up", || {
        stores[old].get(b"after").unwrap() == Some(b"failover".to_vec())
    });
    assert!(networks.iter().all(|n| n.stats().delivered > 0));
    for node in &mut nodes {
        node.shutdown();
    }
    for network in &networks {
        network.shutdown();
    }
}

struct Endpoint {
    _dir: TempDir,
    _store: StorageEngine,
    node: Node,
    network: Arc<NetworkTransport>,
}
fn endpoint(certificates: &Certificates, customize: impl FnOnce(&mut NetworkConfig)) -> Endpoint {
    let dir = TempDir::new().unwrap();
    let mut store = engine(&dir);
    let mut config = NetworkConfig::new(
        1,
        "127.0.0.1:0".parse().unwrap(),
        vec![
            certificates.peer(1, "127.0.0.1:9".parse().unwrap()),
            certificates.peer(2, "127.0.0.1:9".parse().unwrap()),
        ],
    );
    customize(&mut config);
    let network = Arc::new(NetworkTransport::bind(config, certificates.identity(0)).unwrap());
    let node = Node::start(node_config(1), &mut store, network.clone()).unwrap();
    network.attach(node.mailbox()).unwrap();
    Endpoint {
        _dir: dir,
        _store: store,
        node,
        network,
    }
}
impl Drop for Endpoint {
    fn drop(&mut self) {
        self.node.shutdown();
        self.network.shutdown();
    }
}

#[test]
fn rejects_missing_or_unpinned_client_certificate_and_spoofed_frames() {
    let certificates = Certificates::new();
    let endpoint = endpoint(&certificates, |_| {});
    let address = endpoint.network.local_addr();
    // No client cert, then a CA-signed cert that has no voter pin.
    for identity in [None, Some(3)] {
        let rejected = endpoint.network.stats().rejected;
        let mut stream = connect(address, certificates.client(identity));
        let _ = stream.write_all(&wire(&heartbeat(2, 1)));
        let _ = stream.flush();
        let _ = stream.read(&mut [0; 1]);
        until("unauthorized TLS client rejected", || {
            endpoint.network.stats().rejected > rejected
        });
    }
    let mut attacks = vec![];
    attacks.push(wire(&heartbeat(3, 1))); // certificate 2 cannot claim voter 3
    let mut oversized = wire(&heartbeat(2, 1));
    oversized[8..12].copy_from_slice(&u32::MAX.to_be_bytes());
    attacks.push(oversized);
    let mut other_cluster = wire(&heartbeat(2, 1));
    other_cluster[28] ^= 1;
    attacks.push(other_cluster);
    let mut inner_spoof = wire(&heartbeat(3, 1));
    inner_spoof[12..20].copy_from_slice(&2u64.to_be_bytes());
    attacks.push(inner_spoof);
    let mut bad_magic = wire(&heartbeat(2, 1));
    bad_magic[0] ^= 1;
    attacks.push(bad_magic);
    let mut malformed = wire(&heartbeat(2, 1));
    malformed.truncate(60);
    malformed[8..12].copy_from_slice(&1u32.to_be_bytes());
    malformed.push(0xff);
    attacks.push(malformed);
    for bytes in attacks {
        let rejected = endpoint.network.stats().rejected;
        let delivered = endpoint.network.stats().delivered;
        let mut stream = connect(address, certificates.client(Some(1)));
        stream.write_all(&bytes).unwrap();
        stream.flush().unwrap();
        let _ = stream.read(&mut [0; 1]);
        until("hostile frame rejected", || {
            endpoint.network.stats().rejected > rejected
        });
        assert_eq!(endpoint.network.stats().delivered, delivered);
    }
    let before = endpoint.network.stats().delivered;
    let mut stream = connect(address, certificates.client(Some(1)));
    stream.write_all(&wire(&heartbeat(2, 1))).unwrap();
    stream.flush().unwrap();
    until("authorized frame delivered", || {
        endpoint.network.stats().delivered > before
    });
}

#[test]
fn limits_connections_frame_deadline_and_nonblocking_queue_and_shutdown() {
    let certificates = Certificates::new();
    let stalled = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = endpoint(&certificates, |c| {
        c.max_connections = 1;
        c.queue_capacity = 1;
        c.io_timeout = Duration::from_millis(350);
        c.peers[0].address = stalled.local_addr().unwrap();
    });
    // Fill the sole handshake slot, then observe rejection of the next socket.
    let _first = TcpStream::connect(endpoint.network.local_addr()).unwrap();
    std::thread::sleep(Duration::from_millis(30));
    let _second = TcpStream::connect(endpoint.network.local_addr()).unwrap();
    until("connection cap", || endpoint.network.stats().rejected > 0);
    let rejected = endpoint.network.stats().rejected;
    until("handshake deadline", || {
        endpoint.network.stats().rejected > rejected
    });
    let mut stream = connect(endpoint.network.local_addr(), certificates.client(Some(1)));
    stream.conn.complete_io(&mut stream.sock).unwrap();
    let rejected = endpoint.network.stats().rejected;
    // One byte cannot extend the complete-frame deadline.
    stream.write_all(b"S").unwrap();
    stream.flush().unwrap();
    until("partial frame deadline", || {
        endpoint.network.stats().rejected > rejected
    });
    let start = Instant::now();
    let mut refused = 0;
    for _ in 0..1000 {
        if endpoint.network.send(heartbeat(1, 2)).is_err() {
            refused += 1;
        }
    }
    assert!(refused > 900, "queue must bound admission");
    assert!(
        start.elapsed() < Duration::from_millis(300),
        "send must never wait for TLS"
    );
    assert!(endpoint.network.send(heartbeat(2, 3)).is_err());
    let mut wrong_cluster = heartbeat(1, 2);
    wrong_cluster.configuration[0] ^= 1;
    assert!(endpoint.network.send(wrong_cluster).is_err());
    let start = Instant::now();
    endpoint.network.shutdown();
    assert!(start.elapsed() < Duration::from_secs(1));
    assert!(endpoint.network.send(heartbeat(1, 2)).is_err());
}

#[test]
fn outgoing_tls_requires_server_pin_and_hostname_even_with_a_trusted_ca() {
    let certificates = Certificates::new();
    let receiver = endpoint(&certificates, |_| {});
    for bad_pin in [true, false] {
        let dir = TempDir::new().unwrap();
        let mut store = engine(&dir);
        let mut remote = certificates.peer(0, receiver.network.local_addr());
        if bad_pin {
            remote.certificate_pin = certificate_pin(certificates.nodes[3].cert.der());
        } else {
            remote.server_name = "wrong.local".into();
        }
        let config = NetworkConfig::new(
            2,
            "127.0.0.1:0".parse().unwrap(),
            vec![remote, certificates.peer(2, "127.0.0.1:9".parse().unwrap())],
        );
        let network = Arc::new(NetworkTransport::bind(config, certificates.identity(1)).unwrap());
        let mut node = Node::start(node_config(2), &mut store, network.clone()).unwrap();
        network.attach(node.mailbox()).unwrap();
        let before = receiver.network.stats().delivered;
        network.send(heartbeat(2, 1)).unwrap();
        until("server pin or hostname mismatch", || {
            network.stats().send_errors > 0
        });
        assert_eq!(receiver.network.stats().delivered, before);
        node.shutdown();
        network.shutdown();
    }
}

#[test]
fn tiny_repeated_fields_cannot_bypass_the_decode_memory_budget() {
    let certificates = Certificates::new();
    let endpoint = endpoint(&certificates, |c| {
        c.max_frame_bytes = 1024;
        c.buffer_bytes = 2048;
    });
    let mut bytes = wire(&heartbeat(2, 1));
    for _ in 0..200 {
        bytes.extend_from_slice(&[0x3a, 0]);
    }
    let length = (bytes.len() - 60) as u32;
    bytes[8..12].copy_from_slice(&length.to_be_bytes());
    let before = endpoint.network.stats().rejected;
    let mut stream = connect(endpoint.network.local_addr(), certificates.client(Some(1)));
    stream.write_all(&bytes).unwrap();
    stream.flush().unwrap();
    until("decoded memory budget", || {
        endpoint.network.stats().rejected > before
    });
    assert_eq!(endpoint.network.stats().delivered, 0);
    drop(stream);
    // The failed admission must release its buffer permits.
    let mut stream = connect(endpoint.network.local_addr(), certificates.client(Some(1)));
    stream.write_all(&wire(&heartbeat(2, 1))).unwrap();
    stream.flush().unwrap();
    until("budget released after rejection", || {
        endpoint.network.stats().delivered == 1
    });
}

#[test]
fn validates_peer_sets_limits_and_mailbox_ownership() {
    let certificates = Certificates::new();
    let endpoint = endpoint(&certificates, |_| {});
    assert!(endpoint.network.attach(endpoint.node.mailbox()).is_err());
    for case in 0..5 {
        let mut config = NetworkConfig::new(
            1,
            "127.0.0.1:0".parse().unwrap(),
            vec![certificates.peer(1, "127.0.0.1:9".parse().unwrap())],
        );
        match case {
            0 => config.peers[0].id = 1,
            1 => config.peers.push(config.peers[0].clone()),
            2 => {
                config.peers[0].certificate_pin = certificate_pin(certificates.nodes[0].cert.der())
            }
            3 => config.buffer_bytes = 1,
            _ => config.queue_capacity = 0,
        }
        assert!(NetworkTransport::bind(config, certificates.identity(0)).is_err());
    }
}
