//! Quorum commits for SpydDB storage batches using raft-rs.
//!
//! This core is integrated with physical storage writes. Server activation,
//! snapshots and membership changes remain incomplete. Database query/session
//! fencing and the bounded mutual-TLS transport are available separately.

mod durable;
pub mod multiraft;
pub mod network;
use durable::{DurableLog, decode_image};
use parking_lot::RwLock;
use protobuf::Message as PbMessage;
use raft::{RawNode, StateRole, prelude::*};
use sha2::{Digest, Sha256};
use spyd_core::{SpydError, SpydResult};
use spyd_storage::{
    BatchOperation, MAX_BATCH_PAYLOAD, ReplicaApply, StorageEngine, StorageReplication,
    wal::{Record, RecordType},
};
use std::collections::{HashMap, HashSet};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
    mpsc,
};
use std::time::{Duration, Instant};

pub use raft::eraftpb::{Message as RaftMessage, MessageType};

/// Sending must be bounded/non-blocking; transport errors are peer unavailability.
/// Implementations must authenticate peers before delivering to the mailbox.
pub trait Transport: Send + Sync {
    fn send(&self, envelope: Envelope) -> Result<(), String>;
}

/// Identifies the immutable cluster configuration on every peer message.
/// The network transport must additionally authenticate its sender.
#[derive(Clone, Debug)]
pub struct Envelope {
    pub configuration: [u8; 32],
    pub message: RaftMessage,
}

/// Multiplexed message envelope for Multi-Raft shard groups sharing one
/// [`GroupTransport`].
#[derive(Clone, Debug)]
pub struct GroupEnvelope {
    pub group_id: u64,
    pub configuration: [u8; 32],
    pub message: RaftMessage,
}

/// Non-blocking peer transport carrying multiplexed Multi-Raft shard frames.
pub trait GroupTransport: Send + Sync {
    fn send(&self, envelope: GroupEnvelope) -> Result<(), String>;
}

/// Hash the initial application image before bootstrapping a new cluster.
/// Every voter must be seeded with this exact image; existing stores are
/// never silently combined. Node-local consensus keys are excluded.
pub fn state_digest(engine: &StorageEngine) -> SpydResult<[u8; 32]> {
    let mut digest = Sha256::new();
    let mut next = Vec::new();
    loop {
        let batch = engine.scan_batch(&next, None, 256)?;
        for (key, value) in batch.entries {
            if key.first() == Some(&0x7B) {
                continue;
            }
            digest.update((key.len() as u64).to_le_bytes());
            digest.update(&key);
            digest.update((value.len() as u64).to_le_bytes());
            digest.update(&value);
        }
        match batch.resume {
            Some(resume) => next = resume,
            None => break,
        }
    }
    Ok(digest.finalize().into())
}

#[derive(Clone)]
pub struct NodeConfig {
    pub id: u64,
    pub cluster_id: [u8; 16],
    pub voters: Vec<u64>,
    /// Expected identical initial state. None requires an empty application
    /// store. Retain this bootstrap identity in configuration after restart.
    pub bootstrap_digest: Option<[u8; 32]>,
    pub tick: Duration,
    pub election_ticks: usize,
    pub request_timeout: Duration,
    /// Explicit admission limit until snapshot/log compaction is implemented.
    pub max_log_bytes: usize,
}
impl NodeConfig {
    pub fn new(id: u64, cluster_id: [u8; 16], voters: Vec<u64>) -> Self {
        Self {
            id,
            cluster_id,
            voters,
            bootstrap_digest: None,
            tick: Duration::from_millis(50),
            election_ticks: 10,
            request_timeout: Duration::from_secs(3),
            max_log_bytes: 64 * 1024 * 1024,
        }
    }
}

#[derive(Debug, Default, Clone)]
pub struct NodeStatus {
    pub id: u64,
    pub term: u64,
    pub leader: u64,
    pub is_leader: bool,
    pub committed: u64,
    pub applied: u64,
    pub failure: Option<String>,
}

type Reply = mpsc::SyncSender<Result<u64, (bool, String)>>;
enum Event {
    Message(RaftMessage, Vec<tokio::sync::OwnedSemaphorePermit>),
    Propose {
        context: Vec<u8>,
        data: Vec<u8>,
        reply: Reply,
        expected_term: Option<u64>,
    },
    Read {
        context: Vec<u8>,
        reply: Reply,
    },
    Campaign,
    Transfer(u64),
    /// Add or remove a voter. `add` names the answer so a caller learns whether
    /// the change was accepted, not only whether it was queued.
    ChangeVoter {
        target: u64,
        add: bool,
        reply: Reply,
    },
    Compact {
        through_index: Option<u64>,
        reply: Reply,
    },
    Stop,
}
#[derive(Clone)]
pub struct Mailbox {
    sender: mpsc::SyncSender<Event>,
    /// The voters, which a committed membership change replaces. A message from
    /// a node that was removed after the change is refused, and one from a node
    /// it added is accepted, without restarting anything.
    voters: Arc<RwLock<HashSet<u64>>>,
    id: u64,
    configuration: [u8; 32],
}
impl Mailbox {
    /// Only a trusted/authenticated transport may call this entry point.
    pub fn step(&self, envelope: Envelope) -> SpydResult<()> {
        self.step_with_budget(envelope, Vec::new())
    }
    fn step_with_budget(
        &self,
        envelope: Envelope,
        budget: Vec<tokio::sync::OwnedSemaphorePermit>,
    ) -> SpydResult<()> {
        if envelope.configuration != self.configuration {
            return Err(error("peer belongs to a different consensus configuration"));
        }
        let message = envelope.message;
        if message.to != self.id
            || !self.voters.read().contains(&message.from)
            || message.compute_size() as usize > MAX_BATCH_PAYLOAD * 2
        {
            return Err(error("invalid consensus peer, destination, or frame size"));
        }
        self.sender
            .try_send(Event::Message(message, budget))
            .map_err(|_| error("the consensus mailbox is full or stopped"))
    }
}

struct Gate {
    sender: mpsc::SyncSender<Event>,
    status: Arc<RwLock<NodeStatus>>,
    timeout: Duration,
    stopped: Arc<AtomicBool>,
    nonce: [u8; 16],
    next: AtomicU64,
}
impl Gate {
    fn context(&self) -> Vec<u8> {
        let mut bytes = self.nonce.to_vec();
        bytes.extend_from_slice(&self.next.fetch_add(1, Ordering::Relaxed).to_le_bytes());
        bytes
    }
    fn request(&self, write: bool, event: impl FnOnce(Reply) -> Event) -> SpydResult<u64> {
        if self.stopped.load(Ordering::Acquire) {
            return Err(replication_error("the consensus worker is stopped", false));
        }
        let status = self.status.read().clone();
        if let Some(failure) = status.failure {
            return Err(replication_error(&failure, false));
        }
        if !status.is_leader {
            return Err(replication_error(
                &format!("not the leader; current leader is {}", status.leader),
                false,
            ));
        }
        let (reply, receiver) = mpsc::sync_channel(1);
        self.sender.try_send(event(reply)).map_err(|_| {
            replication_error("the consensus request queue is full or stopped", false)
        })?;
        receiver
            .recv_timeout(self.timeout)
            .map_err(|_| {
                replication_error(
                    if write {
                        "consensus write timed out; commit outcome is unknown"
                    } else {
                        "consensus read barrier timed out"
                    },
                    write,
                )
            })?
            .map_err(|(unknown, reason)| replication_error(&reason, write && unknown))
    }
}
impl StorageReplication for Gate {
    fn commit(&self, operations: &[BatchOperation], expected_term: Option<u64>) -> SpydResult<()> {
        // Reserve room for the atomic applied-index operation in the local WAL.
        if 4 + operations
            .iter()
            .map(BatchOperation::encoded_len)
            .sum::<usize>()
            > MAX_BATCH_PAYLOAD - 256
        {
            return Err(error(
                "replicated batch exceeds the WAL limit including consensus metadata",
            ));
        }
        let data = Record::Batch {
            operations: operations.to_vec(),
        }
        .encode(0)?;
        self.request(true, |reply| Event::Propose {
            context: self.context(),
            data,
            reply,
            expected_term,
        })?;
        Ok(())
    }
    fn read_barrier(&self) -> SpydResult<u64> {
        self.request(false, |reply| Event::Read {
            context: self.context(),
            reply,
        })
    }
}

/// Lifecycle owner. Dropping it stops and joins the worker. The storage gate
/// remains installed and refuses writes until a matching node is reattached
/// after reopening, rather than silently becoming standalone.
pub struct Node {
    mailbox: Mailbox,
    gate: Arc<Gate>,
    thread: Option<std::thread::JoinHandle<()>>,
}
impl Node {
    pub fn start(
        mut config: NodeConfig,
        engine: &StorageEngine,
        transport: Arc<dyn Transport>,
    ) -> SpydResult<Self> {
        config.voters.sort_unstable();
        if config.id == 0
            || config.cluster_id == [0; 16]
            || !config.voters.contains(&config.id)
            || config.voters.len() > 256
            || config.voters.contains(&0)
            || config.voters.windows(2).any(|pair| pair[0] == pair[1])
            || config.tick.is_zero()
            || config.tick > Duration::from_secs(1)
            || config.election_ticks < 3
            || config.request_timeout.is_zero()
            || config.request_timeout > Duration::from_secs(60)
            || config.max_log_bytes < MAX_BATCH_PAYLOAD * 2
        {
            return Err(error("invalid consensus configuration"));
        }
        let expected_image: [u8; 32] = config
            .bootstrap_digest
            .unwrap_or_else(|| Sha256::digest([]).into());
        let mut fingerprint = Sha256::new();
        fingerprint.update(config.cluster_id);
        fingerprint.update(expected_image);
        let configuration: [u8; 32] = fingerprint.finalize().into();
        let mut binding = config.cluster_id.to_vec();
        binding.extend_from_slice(&config.id.to_le_bytes());
        binding.extend_from_slice(&configuration);
        let apply = engine.replica_apply_handle()?;
        if let Some(previous) = apply.get(&[0x7B, 0])? {
            if previous != binding {
                return Err(error("durable cluster/node configuration mismatch"));
            }
        } else if state_digest(engine)? != expected_image {
            return Err(error(
                "initial application state differs from the configured bootstrap image",
            ));
        }
        let log = DurableLog::open(apply.clone(), &config.voters, config.max_log_bytes)?;
        let raft_config = raft::Config {
            id: config.id,
            election_tick: config.election_ticks,
            heartbeat_tick: 1,
            applied: apply.applied_index()?,
            check_quorum: true,
            pre_vote: true,
            max_size_per_msg: MAX_BATCH_PAYLOAD as u64 + 4096,
            max_committed_size_per_ready: MAX_BATCH_PAYLOAD as u64,
            max_inflight_msgs: 32,
            ..Default::default()
        };
        raft_config.validate().map_err(|e| error(&e.to_string()))?;
        let logger = slog::Logger::root(slog::Discard, slog::o!());
        let raw = RawNode::new(&raft_config, log, &logger).map_err(|e| error(&e.to_string()))?;
        let (sender, receiver) = mpsc::sync_channel(256);
        let stopped = Arc::new(AtomicBool::new(false));
        let status = Arc::new(RwLock::new(NodeStatus {
            id: config.id,
            ..Default::default()
        }));
        let mut nonce = [0u8; 16];
        getrandom::getrandom(&mut nonce)
            .map_err(|e| error(&format!("cannot create request identity: {e}")))?;
        let gate = Arc::new(Gate {
            sender: sender.clone(),
            status: status.clone(),
            timeout: config.request_timeout,
            stopped: stopped.clone(),
            nonce,
            next: AtomicU64::new(1),
        });
        engine.attach_replication(&binding, gate.clone())?;
        // The durable configuration, not the bootstrap list: a node that a
        // committed change added or removed must read correctly after a restart,
        // which is the whole point of dynamic membership.
        let configured = raw.store().voters();
        let voters = Arc::new(RwLock::new(
            configured.into_iter().collect::<HashSet<u64>>(),
        ));
        let mailbox = Mailbox {
            sender,
            voters: Arc::clone(&voters),
            id: config.id,
            configuration,
        };
        let thread = std::thread::Builder::new()
            .name(format!("spyddb-raft-{}", config.id))
            .spawn(move || {
                let mut worker = Worker {
                    raw,
                    apply,
                    transport,
                    configuration,
                    pending: HashMap::new(),
                    reads: Vec::new(),
                    status: status.clone(),
                    voters,
                    next_change: 0,
                    timeout: config.request_timeout,
                };
                let result = worker.run(receiver, config.tick, &stopped);
                if let Err(reason) = &result {
                    status.write().failure = Some(reason.to_string());
                }
                stopped.store(true, Ordering::Release);
                status.write().is_leader = false;
                for (_, pending) in worker.pending.drain() {
                    let _ = pending.reply.send(Err((
                        true,
                        "consensus stopped; proposal outcome may be unknown".to_owned(),
                    )));
                }
            })
            .map_err(|e| error(&e.to_string()))?;
        Ok(Self {
            mailbox,
            gate,
            thread: Some(thread),
        })
    }
    pub fn mailbox(&self) -> Mailbox {
        self.mailbox.clone()
    }
    pub fn status(&self) -> NodeStatus {
        self.gate.status.read().clone()
    }
    pub fn campaign(&self) -> SpydResult<()> {
        self.mailbox
            .sender
            .try_send(Event::Campaign)
            .map_err(|_| error("consensus mailbox unavailable"))
    }
    /// The voters this node currently accepts peer messages from.
    ///
    /// It is the durable configuration, not the bootstrap list, so a node that
    /// a committed change added or removed reads correctly without a restart.
    pub fn voters(&self) -> Vec<u64> {
        let mut voters: Vec<u64> = self.mailbox.voters.read().iter().copied().collect();
        voters.sort_unstable();
        voters
    }

    /// Add or remove a voter.
    ///
    /// The change is proposed through the log, so it is committed by a quorum
    /// of the *current* configuration and takes effect only once it commits.
    /// One node at a time: adding and removing together would pass through a
    /// configuration that cannot elect, which is why the caller is asked to
    /// issue one change per call.
    pub fn change_voter(&self, target: u64, add: bool) -> SpydResult<()> {
        if target == 0 {
            return Err(error("a voter identifier is not zero"));
        }
        if add && self.mailbox.voters.read().contains(&target) {
            return Err(error("that node is already a voter"));
        }
        if !add && !self.mailbox.voters.read().contains(&target) {
            return Err(error("that node is not a voter"));
        }
        // Removing the last voter would leave no quorum to commit the removal
        // or anything after it.
        if !add && self.mailbox.voters.read().len() == 1 {
            return Err(error("the last voter cannot be removed"));
        }
        let (reply, receiver) = mpsc::sync_channel(1);
        self.mailbox
            .sender
            .try_send(Event::ChangeVoter { target, add, reply })
            .map_err(|_| error("consensus mailbox unavailable"))?;
        match receiver.recv_timeout(self.gate.timeout) {
            Ok(Ok(_)) => Ok(()),
            Ok(Err((unknown, reason))) => Err(replication_error(
                &format!("the membership change: {reason}"),
                unknown,
            )),
            Err(_) => Err(replication_error(
                "the membership change timed out; its outcome is unknown",
                true,
            )),
        }
    }

    /// Request a graceful transfer to a configured voter. Completion is
    /// asynchronous; callers observe the resulting leader/term in status.
    pub fn transfer_leadership(&self, target: u64) -> SpydResult<()> {
        if !self.mailbox.voters.read().contains(&target) {
            return Err(error("leadership target is not a voter"));
        }
        self.mailbox
            .sender
            .try_send(Event::Transfer(target))
            .map_err(|_| error("consensus mailbox unavailable"))
    }
    /// Compact applied log entries up through `through_index` (or the current
    /// applied index when `None`), returning the new compacted floor index.
    pub fn compact_log(&self, through_index: Option<u64>) -> SpydResult<u64> {
        if self.gate.stopped.load(Ordering::Acquire) {
            return Err(replication_error("the consensus worker is stopped", false));
        }
        let (reply, receiver) = mpsc::sync_channel(1);
        self.mailbox
            .sender
            .try_send(Event::Compact {
                through_index,
                reply,
            })
            .map_err(|_| error("consensus mailbox unavailable"))?;
        receiver
            .recv_timeout(self.gate.timeout)
            .map_err(|_| replication_error("log compaction timed out", false))?
            .map_err(|(_, reason)| replication_error(&reason, false))
    }

    /// Stop and join consensus processing; the installed storage gate remains
    /// fenced. Reopening and attaching a matching node is required to resume.
    pub fn shutdown(&mut self) {
        self.gate.stopped.store(true, Ordering::Release);
        let _ = self.mailbox.sender.try_send(Event::Stop);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}
impl Drop for Node {
    fn drop(&mut self) {
        self.shutdown();
    }
}
struct Pending {
    reply: Reply,
    deadline: Instant,
    term: u64,
    fence: u64,
}
struct Worker {
    raw: RawNode<DurableLog>,
    apply: ReplicaApply,
    transport: Arc<dyn Transport>,
    configuration: [u8; 32],
    pending: HashMap<Vec<u8>, Pending>,
    reads: Vec<(u64, Vec<u8>)>,
    status: Arc<RwLock<NodeStatus>>,
    /// The voters, replaced when a membership change commits.
    voters: Arc<RwLock<HashSet<u64>>>,
    /// The next context for a membership request, so two changes cannot share
    /// one and be answered by the first one's reply.
    next_change: u64,
    timeout: Duration,
}
const PIPELINE_DRAIN_LIMIT: usize = 64;

impl Worker {
    fn handle_event(&mut self, event: Event, queued_propose_bytes: &mut usize) -> SpydResult<bool> {
        match event {
            Event::Message(message, _budget) => {
                if let Err(e) = self.raw.step(message) {
                    log::debug!("rejected raft step: {e}");
                }
            }
            Event::Campaign => self.raw.campaign().map_err(|e| error(&e.to_string()))?,
            Event::Transfer(target) => {
                if self.raw.raft.state == StateRole::Leader {
                    self.raw.transfer_leader(target);
                }
            }
            Event::ChangeVoter { target, add, reply } => {
                if self.raw.raft.state != StateRole::Leader {
                    let _ = reply.send(Err((false, "not leader".to_owned())));
                } else if self.pending.len() >= 256 {
                    let _ = reply.send(Err((
                        false,
                        "consensus pending-request limit reached; the change was not proposed"
                            .to_owned(),
                    )));
                } else {
                    // A change of one voter, which raft accepts as a v2
                    // change with one step. Adding and removing one at a
                    // time keeps a cluster at a quorum it can still elect
                    // from at every step.
                    let mut single = ConfChangeSingle {
                        node_id: target,
                        ..Default::default()
                    };
                    single.set_change_type(if add {
                        ConfChangeType::AddNode
                    } else {
                        ConfChangeType::RemoveNode
                    });
                    let mut change = ConfChangeV2::default();
                    change.mut_changes().push(single);
                    self.next_change = self.next_change.saturating_add(1);
                    let mut context = b"conf".to_vec();
                    context.extend_from_slice(&self.next_change.to_be_bytes());
                    match self.raw.propose_conf_change(context.clone(), change) {
                        Err(reason) => {
                            let _ = reply.send(Err((
                                false,
                                format!("the change was not accepted: {reason}"),
                            )));
                        }
                        Ok(()) => {
                            self.pending.insert(
                                context,
                                Pending {
                                    reply,
                                    deadline: Instant::now() + self.timeout,
                                    term: self.raw.raft.term,
                                    fence: self.raw.raft.raft_log.last_index(),
                                },
                            );
                        }
                    }
                }
            }
            Event::Compact {
                through_index,
                reply,
            } => {
                let target = match through_index {
                    Some(idx) => Ok(idx),
                    None => self.apply.applied_index(),
                };
                match target.and_then(|idx| self.raw.mut_store().compact_log(idx)) {
                    Ok(floor) => {
                        let _ = reply.send(Ok(floor));
                    }
                    Err(e) => {
                        let _ = reply.send(Err((false, e.to_string())));
                    }
                }
            }
            Event::Stop => return Ok(false),
            Event::Propose {
                context,
                data,
                reply,
                expected_term,
            } => {
                let projected = self
                    .raw
                    .store()
                    .bytes
                    .saturating_add(*queued_propose_bytes)
                    .saturating_add(data.len())
                    .saturating_add(4096);
                if self.pending.len() >= 256 {
                    let _ = reply.send(Err((
                        false,
                        "consensus pending-request limit reached; request was not proposed"
                            .to_owned(),
                    )));
                } else if self.raw.raft.state != StateRole::Leader
                    || expected_term.is_some_and(|term| term != self.raw.raft.term)
                {
                    let _ = reply.send(Err((
                        false,
                        "leadership changed; write was not proposed".to_owned(),
                    )));
                } else if projected > self.raw.store().limit {
                    let _ = reply.send(Err((
                        false,
                        "consensus log admission budget exhausted; snapshot/compaction required"
                            .to_owned(),
                    )));
                } else {
                    let len = data.len();
                    if let Err(reason) = self.raw.propose(context.clone(), data) {
                        let _ = reply
                            .send(Err((false, format!("proposal was not accepted: {reason}"))));
                    } else {
                        *queued_propose_bytes = queued_propose_bytes.saturating_add(len);
                        self.pending.insert(
                            context,
                            Pending {
                                reply,
                                deadline: Instant::now() + self.timeout,
                                term: self.raw.raft.term,
                                fence: self.raw.raft.raft_log.last_index(),
                            },
                        );
                    }
                }
            }
            Event::Read { context, reply } => {
                if self.pending.len() >= 256 {
                    let _ = reply.send(Err((
                        false,
                        "consensus pending-request limit reached; request was not proposed"
                            .to_owned(),
                    )));
                } else if self.raw.raft.state != StateRole::Leader {
                    let _ = reply.send(Err((false, "not leader".to_owned())));
                } else {
                    self.raw.read_index(context.clone());
                    self.pending.insert(
                        context,
                        Pending {
                            reply,
                            deadline: Instant::now() + self.timeout,
                            term: self.raw.raft.term,
                            fence: self.raw.raft.raft_log.last_index(),
                        },
                    );
                }
            }
        }
        Ok(true)
    }

    fn run(
        &mut self,
        receiver: mpsc::Receiver<Event>,
        tick: Duration,
        stop: &AtomicBool,
    ) -> SpydResult<()> {
        let mut next_tick = Instant::now() + tick;
        while !stop.load(Ordering::Acquire) {
            let mut queued_propose_bytes = 0usize;
            let mut should_stop = false;
            match receiver.recv_timeout(next_tick.saturating_duration_since(Instant::now())) {
                Ok(event) => {
                    if !self.handle_event(event, &mut queued_propose_bytes)? {
                        break;
                    }
                    // Coalesce immediately queued proposals, reads, and peer messages
                    // before flushing one Ready + WAL sync cycle.
                    for _ in 0..PIPELINE_DRAIN_LIMIT {
                        if self.pending.len() >= 256 {
                            break;
                        }
                        match receiver.try_recv() {
                            Ok(next) => {
                                if !self.handle_event(next, &mut queued_propose_bytes)? {
                                    should_stop = true;
                                    break;
                                }
                            }
                            Err(_) => break,
                        }
                    }
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
            if should_stop {
                break;
            }
            if Instant::now() >= next_tick {
                self.raw.tick();
                next_tick = Instant::now() + tick;
            }
            self.ready()?;
            let applied = self.apply.applied_index()?;
            self.reads.retain(|(index, context)| {
                let Some(pending) = self.pending.get(context) else {
                    return false;
                };
                if applied >= (*index).max(pending.fence)
                    && self.raw.raft.state == StateRole::Leader
                    && self.raw.raft.term == pending.term
                {
                    let pending = self.pending.remove(context).expect("present");
                    let _ = pending.reply.send(Ok(pending.term));
                    false
                } else {
                    true
                }
            });
            let now = Instant::now();
            self.pending.retain(|_, pending| {
                if now >= pending.deadline
                    || pending.term != self.raw.raft.term
                    || self.raw.raft.state != StateRole::Leader
                {
                    let _ = pending.reply.send(Err((
                        true,
                        "quorum unavailable or leadership changed; proposal outcome may be unknown"
                            .to_owned(),
                    )));
                    false
                } else {
                    true
                }
            });
            *self.status.write() = NodeStatus {
                id: self.raw.raft.id,
                term: self.raw.raft.term,
                leader: self.raw.raft.leader_id,
                is_leader: self.raw.raft.state == StateRole::Leader,
                committed: self.raw.raft.raft_log.committed,
                applied,
                failure: None,
            };
        }
        Ok(())
    }
    fn ready(&mut self) -> SpydResult<()> {
        while self.raw.has_ready() {
            let mut ready = self.raw.ready();
            if !ready.snapshot().is_empty() {
                // A leader that compacted past this follower's log sends its
                // applied state instead. The image is installed as the new
                // application state at the snapshot's index, so the entries that
                // follow it apply consecutively; the log and the consensus
                // metadata belong to this node and are left alone.
                let snapshot = ready.snapshot().clone();
                let metadata = snapshot.get_metadata();
                let index = metadata.index;
                let term = metadata.term;
                let conf = metadata.get_conf_state().clone();
                let image = decode_image(&snapshot.data)
                    .map_err(|e| error(&format!("a snapshot image is damaged: {e}")))?;
                self.apply
                    .install_image(index, &image)
                    .map_err(|e| error(&format!("a snapshot could not be installed: {e}")))?;
                self.raw
                    .mut_store()
                    .install_snapshot_state(index, term, &conf)?;
                *self.voters.write() = conf.get_voters().iter().copied().collect();
            }
            self.raw.mut_store().persist(ready.entries(), ready.hs())?;
            for state in ready.take_read_states() {
                self.reads.push((state.index, state.request_ctx));
            }
            for message in ready
                .take_messages()
                .into_iter()
                .chain(ready.take_persisted_messages())
            {
                self.send(message);
            }
            self.apply_entries(ready.take_committed_entries())?;
            let mut light = self.raw.advance(ready);
            if let Some(commit) = light.commit_index() {
                let mut hs = self.raw.store().memory.rl().hard_state().clone();
                hs.commit = commit;
                self.raw.mut_store().persist(&[], Some(&hs))?;
            }
            for message in light.take_messages() {
                self.send(message);
            }
            self.apply_entries(light.take_committed_entries())?;
            self.raw.advance_apply();
        }
        Ok(())
    }
    fn apply_entries(&mut self, entries: Vec<Entry>) -> SpydResult<()> {
        for entry in entries {
            if entry.index <= self.apply.applied_index()? {
                continue;
            }
            // A membership change is a committed entry like any other, and it is
            // applied here: the voter set and the durable configuration are both
            // replaced, so a restart reads the membership the cluster actually
            // agreed on rather than the one it bootstrapped with.
            if matches!(
                entry.get_entry_type(),
                EntryType::EntryConfChange | EntryType::EntryConfChangeV2
            ) {
                let conf = self.apply_conf_change(&entry)?;
                self.raw.mut_store().persist_conf_state(&conf)?;
                *self.voters.write() = conf.get_voters().iter().copied().collect();
                if let Some(pending) = self.pending.remove(entry.context.as_ref()) {
                    let _ = pending.reply.send(Ok(entry.term));
                }
                // The application index advances over a membership entry too, so
                // the next entry's index is contiguous.
                self.apply.apply_committed(entry.index, &[])?;
                continue;
            }
            if entry.get_entry_type() != EntryType::EntryNormal {
                return Err(error("an unknown consensus entry type"));
            }
            let operations = if entry.data.is_empty() {
                Vec::new()
            } else {
                decode_batch(&entry.data)?
            };
            if !entry.data.is_empty() {
                failpoint("before-consensus-apply");
            }
            self.apply.apply_committed(entry.index, &operations)?;
            if !entry.data.is_empty() {
                failpoint("after-consensus-apply");
            }
            if let Some(pending) = self.pending.remove(entry.context.as_ref()) {
                let _ = pending.reply.send(Ok(entry.term));
            }
        }
        Ok(())
    }
    /// Apply the membership change a committed entry carries.
    fn apply_conf_change(&mut self, entry: &Entry) -> SpydResult<ConfState> {
        use protobuf::Message as PbMessage;
        match entry.get_entry_type() {
            EntryType::EntryConfChange => {
                let change =
                    ConfChange::parse_from_bytes(&entry.data).map_err(|e| error(&e.to_string()))?;
                self.raw
                    .apply_conf_change(&change)
                    .map_err(|e| error(&format!("the membership change was refused: {e}")))
            }
            _ => {
                let change = ConfChangeV2::parse_from_bytes(&entry.data)
                    .map_err(|e| error(&e.to_string()))?;
                self.raw
                    .apply_conf_change(&change)
                    .map_err(|e| error(&format!("the membership change was refused: {e}")))
            }
        }
    }

    fn send(&self, message: RaftMessage) {
        if let Err(e) = self.transport.send(Envelope {
            configuration: self.configuration,
            message,
        }) {
            log::debug!("raft peer unavailable: {e}");
        }
    }
}
fn replication_error(message: &str, outcome_unknown: bool) -> SpydError {
    SpydError::Replication {
        message: message.to_owned(),
        outcome_unknown,
    }
}
fn error(message: &str) -> SpydError {
    SpydError::InvalidArgument(format!("consensus: {message}"))
}
fn decode_batch(data: &[u8]) -> SpydResult<Vec<BatchOperation>> {
    if data.len() < 24
        || data[4] != RecordType::Batch as u8
        || data[5..16] != [0; 11]
        || data[20..24] != [0; 4]
    {
        return Err(error("invalid replicated batch frame"));
    }
    let length = u32::from_le_bytes(data[..4].try_into().expect("four bytes")) as usize;
    if length > MAX_BATCH_PAYLOAD - 256 || data.len() != length + 24 {
        return Err(error("invalid replicated batch length"));
    }
    let checksum = crc32c::crc32c_append(crc32c::crc32c(&data[..16]), &data[24..]);
    if checksum != u32::from_le_bytes(data[16..20].try_into().expect("four bytes")) {
        return Err(error("replicated batch checksum mismatch"));
    }
    match Record::decode(RecordType::Batch, &data[24..])? {
        Record::Batch { operations } => Ok(operations),
        _ => unreachable!(),
    }
}

#[cfg(feature = "failpoints")]
fn failpoint(name: &str) {
    if std::env::var_os("SPYD_RAFT_FAILPOINT").is_some_and(|point| point == name) {
        std::process::abort();
    }
}
#[cfg(not(feature = "failpoints"))]
fn failpoint(_: &str) {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replicated_frames_validate_lengths_types_checksums_and_limits() {
        let operations = vec![BatchOperation::Put {
            key: b"k".to_vec(),
            value: b"v".to_vec(),
        }];
        let frame = Record::Batch {
            operations: operations.clone(),
        }
        .encode(0)
        .unwrap();
        assert_eq!(decode_batch(&frame).unwrap(), operations);
        for index in [0, 4, 5, 8, 16, 20, frame.len() - 1] {
            let mut damaged = frame.clone();
            damaged[index] ^= 1;
            assert!(
                decode_batch(&damaged).is_err(),
                "accepted corrupted byte {index}"
            );
        }
        for end in 0..frame.len() {
            assert!(decode_batch(&frame[..end]).is_err());
        }
    }
}
