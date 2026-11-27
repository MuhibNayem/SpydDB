//! Bounded peer transport. Each node has its own CA-validated, pinned TLS
//! identity; a trusted CA certificate alone does not authorize a peer ID.
use crate::{Envelope, GroupEnvelope, GroupTransport, Mailbox, RaftMessage, Transport};
use parking_lot::{Mutex, RwLock};
use protobuf::Message;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::net::{SocketAddr, TcpListener};
use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicU64, Ordering},
};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, watch};
use tokio::time::timeout;
use tokio_rustls::{TlsAcceptor, TlsConnector};

const MAGIC: &[u8; 8] = b"SDBRAFT1";
const MAGIC_V2: &[u8; 8] = b"SDBRAFT2";
const HEADER: usize = 60;
const HEADER_V2: usize = 68;
const ALPN: &[u8] = b"spyddb-raft/1";

/// SHA-256 of the complete DER leaf certificate, independent of its PEM encoding.
pub fn certificate_pin(certificate: &CertificateDer<'_>) -> [u8; 32] {
    Sha256::digest(certificate.as_ref()).into()
}

pub struct TlsIdentity {
    pub certificates: Vec<CertificateDer<'static>>,
    pub key: PrivateKeyDer<'static>,
    pub roots: rustls::RootCertStore,
}

#[derive(Clone)]
pub struct Peer {
    pub id: u64,
    pub address: SocketAddr,
    /// DNS name or IP SAN validated by WebPKI on outgoing connections.
    pub server_name: String,
    pub certificate_pin: [u8; 32],
}

pub struct NetworkConfig {
    pub id: u64,
    pub bind: SocketAddr,
    /// All other static voters. Local identity must not appear here.
    pub peers: Vec<Peer>,
    /// Total time allowed for one handshake or complete frame (not each byte).
    pub io_timeout: Duration,
    pub queue_capacity: usize,
    pub max_connections: usize,
    pub max_frame_bytes: usize,
    /// Separate aggregate limits for outgoing and incoming plaintext buffers.
    pub buffer_bytes: usize,
}
impl NetworkConfig {
    pub fn new(id: u64, bind: SocketAddr, peers: Vec<Peer>) -> Self {
        Self {
            id,
            bind,
            max_connections: (peers.len() * 2).max(2),
            peers,
            io_timeout: Duration::from_secs(2),
            queue_capacity: 32,
            max_frame_bytes: spyd_storage::MAX_BATCH_PAYLOAD * 2,
            buffer_bytes: 32 * 1024 * 1024,
        }
    }
}

struct Frame {
    bytes: Vec<u8>,
    _budget: OwnedSemaphorePermit,
}

#[derive(Default)]
struct Counters {
    delivered: AtomicU64,
    rejected: AtomicU64,
    send_errors: AtomicU64,
}
#[derive(Debug, Clone, Copy)]
pub struct NetworkStats {
    pub delivered: u64,
    pub rejected: u64,
    pub send_errors: u64,
}

/// Owns a two-thread async runtime. `send` only reserves bounded memory and
/// queues a frame; socket/TLS work never runs on the consensus worker.
/// Attach the matching node mailbox before campaigning. Dropping/shutting down
/// aborts connections and joins the runtime thread, even during a stalled TLS peer.
pub struct NetworkTransport {
    id: u64,
    address: SocketAddr,
    peers: HashMap<u64, mpsc::Sender<Frame>>,
    mailbox: Arc<OnceLock<Mailbox>>,
    group_mailboxes: Arc<RwLock<HashMap<u64, Mailbox>>>,
    max_frame_bytes: usize,
    budget: Arc<Semaphore>,
    stop: watch::Sender<bool>,
    thread: Mutex<Option<std::thread::JoinHandle<()>>>,
    counters: Arc<Counters>,
}

impl NetworkTransport {
    pub fn bind(config: NetworkConfig, identity: TlsIdentity) -> Result<Self, String> {
        let local_pin = identity
            .certificates
            .first()
            .map(certificate_pin)
            .ok_or("missing local TLS certificate")?;
        let mut ids = HashSet::new();
        let mut pins = HashSet::new();
        if config.id == 0
            || config.peers.len() > 255
            || config.io_timeout.is_zero()
            || config.io_timeout > Duration::from_secs(60)
            || !(1..=256).contains(&config.queue_capacity)
            || !(1..=512).contains(&config.max_connections)
            || !(1024..=spyd_storage::MAX_BATCH_PAYLOAD * 2).contains(&config.max_frame_bytes)
            || config.buffer_bytes < config.max_frame_bytes + HEADER_V2
            || config.buffer_bytes > 256 * 1024 * 1024
            || identity.roots.is_empty()
        {
            return Err("invalid peer transport limits or TLS roots".into());
        }
        for peer in &config.peers {
            if peer.id == 0
                || peer.id == config.id
                || !ids.insert(peer.id)
                || peer.certificate_pin == local_pin
                || !pins.insert(peer.certificate_pin)
                || peer.address.port() == 0
                || ServerName::try_from(peer.server_name.clone()).is_err()
            {
                return Err("invalid or duplicate peer identity/address".into());
            }
        }
        // Explicit providers avoid process-global crypto-provider races.
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
            Arc::new(identity.roots.clone()),
            provider.clone(),
        )
        .build()
        .map_err(|e| e.to_string())?;
        let mut server = rustls::ServerConfig::builder_with_provider(provider.clone())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(|e| e.to_string())?
            .with_client_cert_verifier(verifier)
            .with_single_cert(identity.certificates.clone(), identity.key.clone_key())
            .map_err(|e| e.to_string())?;
        server.alpn_protocols = vec![ALPN.to_vec()];
        server.max_early_data_size = 0;
        let mut client = rustls::ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(|e| e.to_string())?
            .with_root_certificates(identity.roots)
            .with_client_auth_cert(identity.certificates, identity.key)
            .map_err(|e| e.to_string())?;
        client.alpn_protocols = vec![ALPN.to_vec()];
        client.enable_early_data = false;
        let listener = TcpListener::bind(config.bind).map_err(|e| e.to_string())?;
        listener.set_nonblocking(true).map_err(|e| e.to_string())?;
        let address = listener.local_addr().map_err(|e| e.to_string())?;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("spyddb-raft-io")
            .enable_all()
            .build()
            .map_err(|e| e.to_string())?;
        let (stop, mut stopped) = watch::channel(false);
        let mailbox = Arc::new(OnceLock::new());
        let group_mailboxes = Arc::new(RwLock::new(HashMap::new()));
        let counters = Arc::new(Counters::default());
        let budget = Arc::new(Semaphore::new(config.buffer_bytes));
        let incoming = Arc::new(Incoming {
            id: config.id,
            mailbox: mailbox.clone(),
            group_mailboxes: group_mailboxes.clone(),
            pins: config
                .peers
                .iter()
                .map(|p| (p.certificate_pin, p.id))
                .collect(),
            acceptor: TlsAcceptor::from(Arc::new(server)),
            io_timeout: config.io_timeout,
            max_frame_bytes: config.max_frame_bytes,
            budget: Arc::new(Semaphore::new(config.buffer_bytes)),
            counters: counters.clone(),
        });
        let mut peers = HashMap::new();
        let mut workers = Vec::new();
        for peer in config.peers {
            let (sender, receiver) = mpsc::channel(config.queue_capacity);
            peers.insert(peer.id, sender);
            workers.push((peer, receiver));
        }
        let connections = Arc::new(Semaphore::new(config.max_connections));
        let thread_counters = counters.clone();
        let thread =
            std::thread::Builder::new()
                .name(format!("spyddb-raft-net-{}", config.id))
                .spawn(move || {
                    runtime.block_on(async move {
                let listener = match tokio::net::TcpListener::from_std(listener) {
                    Ok(listener) => listener,
                    Err(_) => return,
                };
                let mut tasks = tokio::task::JoinSet::new();
                let connector = TlsConnector::from(Arc::new(client));
                for (peer, receiver) in workers {
                    tasks.spawn(outgoing(peer, receiver, connector.clone(), config.io_timeout,
                        thread_counters.clone()));
                }
                loop {
                    tokio::select! {
                        _ = stopped.changed() => break,
                        Some(_) = tasks.join_next(), if !tasks.is_empty() => {},
                        accepted = listener.accept() => {
                            let Ok((socket, _)) = accepted else { break; };
                            let Ok(permit) = connections.clone().try_acquire_owned() else {
                                thread_counters.rejected.fetch_add(1, Ordering::Relaxed);
                                continue;
                            };
                            let incoming = incoming.clone();
                            tasks.spawn(async move {
                                let _permit = permit;
                                if incoming.receive(socket).await.is_err() {
                                    incoming.counters.rejected.fetch_add(1, Ordering::Relaxed);
                                }
                            });
                        }
                    }
                }
                tasks.abort_all();
                while tasks.join_next().await.is_some() {}
            })
                })
                .map_err(|e| e.to_string())?;
        Ok(Self {
            id: config.id,
            address,
            peers,
            mailbox,
            group_mailboxes,
            max_frame_bytes: config.max_frame_bytes,
            budget,
            stop,
            thread: Mutex::new(Some(thread)),
            counters,
        })
    }
    pub fn local_addr(&self) -> SocketAddr {
        self.address
    }
    pub fn attach(&self, mailbox: Mailbox) -> Result<(), String> {
        if mailbox.id != self.id
            || mailbox.voters.read().len() != self.peers.len() + 1
            || self
                .peers
                .keys()
                .any(|id| !mailbox.voters.read().contains(id))
        {
            return Err("transport peers differ from the consensus voters".into());
        }
        self.mailbox
            .set(mailbox)
            .map_err(|_| "transport mailbox already attached".into())
    }
    /// Attach a mailbox for Multi-Raft shard `group_id`.
    pub fn attach_group(&self, group_id: u64, mailbox: Mailbox) -> Result<(), String> {
        if group_id == 0 {
            return Err("group_id 0 is reserved for single-group attach".into());
        }
        if mailbox.id != self.id
            || !mailbox.voters.read().contains(&self.id)
            || mailbox
                .voters
                .read()
                .iter()
                .any(|id| *id != self.id && !self.peers.contains_key(id))
        {
            return Err("group voters differ from configured transport peers".into());
        }
        self.group_mailboxes.write().insert(group_id, mailbox);
        Ok(())
    }
    /// Detach the mailbox of a stopped shard Raft group.
    pub fn detach_group(&self, group_id: u64) {
        self.group_mailboxes.write().remove(&group_id);
    }
    pub fn stats(&self) -> NetworkStats {
        NetworkStats {
            delivered: self.counters.delivered.load(Ordering::Relaxed),
            rejected: self.counters.rejected.load(Ordering::Relaxed),
            send_errors: self.counters.send_errors.load(Ordering::Relaxed),
        }
    }
    pub fn shutdown(&self) {
        self.stop.send_replace(true);
        if let Some(thread) = self.thread.lock().take() {
            let _ = thread.join();
        }
        self.budget.close();
    }
}
impl Drop for NetworkTransport {
    fn drop(&mut self) {
        self.shutdown();
    }
}
impl Transport for NetworkTransport {
    fn send(&self, envelope: Envelope) -> Result<(), String> {
        if *self.stop.borrow() {
            return Err("peer transport stopped".into());
        }
        let mailbox = self.mailbox.get().ok_or("peer mailbox not attached")?;
        if envelope.message.from != self.id || envelope.configuration != mailbox.configuration {
            return Err("invalid local peer identity/configuration".into());
        }
        let sender = self
            .peers
            .get(&envelope.message.to)
            .ok_or("unknown destination")?;
        let size = envelope.message.compute_size() as usize;
        if size > self.max_frame_bytes {
            return Err("peer frame exceeds configured limit".into());
        }
        let budget = self
            .budget
            .clone()
            .try_acquire_many_owned((size + HEADER) as u32)
            .map_err(|_| "peer transport buffer budget exhausted")?;
        let mut bytes = Vec::with_capacity(size + HEADER);
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&(size as u32).to_be_bytes());
        bytes.extend_from_slice(&self.id.to_be_bytes());
        bytes.extend_from_slice(&envelope.message.to.to_be_bytes());
        bytes.extend_from_slice(&envelope.configuration);
        envelope
            .message
            .write_to_vec(&mut bytes)
            .map_err(|e| e.to_string())?;
        sender
            .try_send(Frame {
                bytes,
                _budget: budget,
            })
            .map_err(|_| "peer queue full or stopped".into())
    }
}
impl GroupTransport for NetworkTransport {
    fn send(&self, envelope: GroupEnvelope) -> Result<(), String> {
        if *self.stop.borrow() {
            return Err("peer transport stopped".into());
        }
        let mailbox = self
            .group_mailboxes
            .read()
            .get(&envelope.group_id)
            .cloned()
            .or_else(|| {
                if envelope.group_id == 0 {
                    self.mailbox.get().cloned()
                } else {
                    None
                }
            })
            .ok_or("group mailbox not attached")?;
        if envelope.message.from != self.id || envelope.configuration != mailbox.configuration {
            return Err("invalid local peer identity/configuration".into());
        }
        let sender = self
            .peers
            .get(&envelope.message.to)
            .ok_or("unknown destination")?;
        let size = envelope.message.compute_size() as usize;
        if size > self.max_frame_bytes {
            return Err("peer frame exceeds configured limit".into());
        }
        let budget = self
            .budget
            .clone()
            .try_acquire_many_owned((size + HEADER_V2) as u32)
            .map_err(|_| "peer transport buffer budget exhausted")?;
        let mut bytes = Vec::with_capacity(size + HEADER_V2);
        bytes.extend_from_slice(MAGIC_V2);
        bytes.extend_from_slice(&(size as u32).to_be_bytes());
        bytes.extend_from_slice(&self.id.to_be_bytes());
        bytes.extend_from_slice(&envelope.message.to.to_be_bytes());
        bytes.extend_from_slice(&envelope.group_id.to_be_bytes());
        bytes.extend_from_slice(&envelope.configuration);
        envelope
            .message
            .write_to_vec(&mut bytes)
            .map_err(|e| e.to_string())?;
        sender
            .try_send(Frame {
                bytes,
                _budget: budget,
            })
            .map_err(|_| "peer queue full or stopped".into())
    }
}

async fn outgoing(
    peer: Peer,
    mut queue: mpsc::Receiver<Frame>,
    connector: TlsConnector,
    deadline: Duration,
    counters: Arc<Counters>,
) {
    let mut connection = None;
    while let Some(frame) = queue.recv().await {
        let sent = timeout(deadline, async {
            if connection.is_none() {
                let socket = TcpStream::connect(peer.address)
                    .await
                    .map_err(|e| e.to_string())?;
                socket.set_nodelay(true).map_err(|e| e.to_string())?;
                let name =
                    ServerName::try_from(peer.server_name.clone()).map_err(|e| e.to_string())?;
                let stream = connector
                    .connect(name, socket)
                    .await
                    .map_err(|e| e.to_string())?;
                let (_, session) = stream.get_ref();
                let leaf = session
                    .peer_certificates()
                    .and_then(|c| c.first())
                    .ok_or("server has no certificate")?;
                if certificate_pin(leaf) != peer.certificate_pin
                    || session.alpn_protocol() != Some(ALPN)
                {
                    return Err("server peer pin or ALPN mismatch".into());
                }
                connection = Some(stream);
            }
            let stream = connection.as_mut().expect("connected");
            stream
                .write_all(&frame.bytes)
                .await
                .map_err(|e| e.to_string())?;
            stream.flush().await.map_err(|e| e.to_string())?;
            Ok::<_, String>(())
        })
        .await;
        if !matches!(sent, Ok(Ok(()))) {
            connection = None;
            counters.send_errors.fetch_add(1, Ordering::Relaxed);
        }
        // A failed frame is dropped. Raft retransmits; never replay a write
        // outside the consensus protocol or hold the byte budget indefinitely.
    }
}
struct Incoming {
    id: u64,
    mailbox: Arc<OnceLock<Mailbox>>,
    group_mailboxes: Arc<RwLock<HashMap<u64, Mailbox>>>,
    pins: HashMap<[u8; 32], u64>,
    acceptor: TlsAcceptor,
    io_timeout: Duration,
    max_frame_bytes: usize,
    budget: Arc<Semaphore>,
    counters: Arc<Counters>,
}
impl Incoming {
    async fn receive(&self, socket: TcpStream) -> Result<(), String> {
        socket.set_nodelay(true).map_err(|e| e.to_string())?;
        let mut stream = timeout(self.io_timeout, self.acceptor.accept(socket))
            .await
            .map_err(|_| "TLS handshake timeout")?
            .map_err(|e| e.to_string())?;
        let (_, session) = stream.get_ref();
        let leaf = session
            .peer_certificates()
            .and_then(|c| c.first())
            .ok_or("missing client certificate")?;
        let peer = *self
            .pins
            .get(&certificate_pin(leaf))
            .ok_or("unauthorized peer certificate")?;
        if session.alpn_protocol() != Some(ALPN) {
            return Err("peer ALPN mismatch".into());
        }
        loop {
            timeout(self.io_timeout, async {
                let mut prefix = [0u8; HEADER];
                stream
                    .read_exact(&mut prefix)
                    .await
                    .map_err(|e| e.to_string())?;
                let (size, from, to, group_id, configuration) = if &prefix[..8] == MAGIC {
                    (
                        u32::from_be_bytes(prefix[8..12].try_into().unwrap()) as usize,
                        u64::from_be_bytes(prefix[12..20].try_into().unwrap()),
                        u64::from_be_bytes(prefix[20..28].try_into().unwrap()),
                        0u64,
                        prefix[28..60].try_into().unwrap(),
                    )
                } else if &prefix[..8] == MAGIC_V2 {
                    let mut rest = [0u8; HEADER_V2 - HEADER];
                    stream
                        .read_exact(&mut rest)
                        .await
                        .map_err(|e| e.to_string())?;
                    let mut cfg = [0u8; 32];
                    cfg[..24].copy_from_slice(&prefix[36..60]);
                    cfg[24..32].copy_from_slice(&rest);
                    (
                        u32::from_be_bytes(prefix[8..12].try_into().unwrap()) as usize,
                        u64::from_be_bytes(prefix[12..20].try_into().unwrap()),
                        u64::from_be_bytes(prefix[20..28].try_into().unwrap()),
                        u64::from_be_bytes(prefix[28..36].try_into().unwrap()),
                        cfg,
                    )
                } else {
                    return Err("invalid peer frame magic".into());
                };
                let mailbox = self
                    .group_mailboxes
                    .read()
                    .get(&group_id)
                    .cloned()
                    .or_else(|| {
                        if group_id == 0 {
                            self.mailbox.get().cloned()
                        } else {
                            None
                        }
                    })
                    .ok_or("peer mailbox not attached")?;
                if size == 0
                    || size > self.max_frame_bytes
                    || from != peer
                    || to != self.id
                    || configuration != mailbox.configuration
                {
                    return Err("invalid peer frame identity, configuration or size".into());
                }
                let budget = self
                    .budget
                    .clone()
                    .try_acquire_many_owned(size as u32)
                    .map_err(|_| "incoming peer buffer budget exhausted")?;
                let mut bytes = vec![0; size];
                stream
                    .read_exact(&mut bytes)
                    .await
                    .map_err(|e| e.to_string())?;
                let overhead = decode_budget(&bytes)?;
                let decoded_budget = self
                    .budget
                    .clone()
                    .try_acquire_many_owned(overhead as u32)
                    .map_err(|_| "incoming peer decode budget exhausted")?;
                let message = RaftMessage::parse_from_bytes(&bytes).map_err(|e| e.to_string())?;
                if message.from != peer || message.to != self.id {
                    return Err("forged message identity".into());
                }
                mailbox
                    .step_with_budget(
                        Envelope {
                            configuration,
                            message,
                        },
                        vec![budget, decoded_budget],
                    )
                    .map_err(|e| e.to_string())?;
                self.counters.delivered.fetch_add(1, Ordering::Relaxed);
                Ok::<_, String>(())
            })
            .await
            .map_err(|_| "peer frame timeout")??;
        }
    }
}

// Charge decoded allocations before invoking protobuf. Tiny repeated entries or
// unknown scalar fields can consume much more memory than their wire size.
// The charge remains attached to the consensus mailbox event until processing.
fn decode_budget(bytes: &[u8]) -> Result<usize, String> {
    fn varint(bytes: &mut &[u8]) -> Result<u64, String> {
        let mut value = 0u64;
        for shift in (0..70).step_by(7) {
            let (&byte, rest) = bytes.split_first().ok_or("truncated protobuf varint")?;
            *bytes = rest;
            if shift == 63 && byte > 1 {
                return Err("protobuf varint overflow".into());
            }
            value |= ((byte & 127) as u64) << shift;
            if byte < 128 {
                return Ok(value);
            }
        }
        Err("protobuf varint overflow".into())
    }
    fn fields(mut bytes: &[u8], top: bool) -> Result<usize, String> {
        let mut count = 0usize;
        while !bytes.is_empty() {
            let tag = varint(&mut bytes)?;
            if tag >> 3 == 0 || tag >> 3 > 0x1fff_ffff {
                return Err("invalid protobuf field".into());
            }
            count += 1;
            let length = match tag & 7 {
                0 => {
                    varint(&mut bytes)?;
                    continue;
                }
                1 => 8,
                2 => {
                    usize::try_from(varint(&mut bytes)?).map_err(|_| "protobuf length overflow")?
                }
                5 => 4,
                _ => return Err("protobuf groups are not supported by peer protocol v1".into()),
            };
            let data = bytes.get(..length).ok_or("truncated protobuf field")?;
            if top && tag == (7 << 3 | 2) {
                count += fields(data, false)?;
            }
            if top && tag == (9 << 3 | 2) {
                return Err(
                    "snapshot transport requires the snapshot installation protocol".into(),
                );
            }
            bytes = &bytes[length..];
        }
        Ok(count)
    }
    Ok(bytes.len() + fields(bytes, true)? * 256 + 1024)
}
