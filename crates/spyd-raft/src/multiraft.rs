//! Multi-Raft engine hosting independent shard Raft groups over a shared
//! [`GroupTransport`]. Each shard group owns its own [`Node`] worker, WAL,
//! election timer, and snapshot/compaction lifecycle so shard failures never
//! stall unrelated shards.

use crate::{
    Envelope, GroupEnvelope, GroupTransport, Mailbox, Node, NodeConfig, NodeStatus, Transport,
};
use parking_lot::RwLock;
use sha2::{Digest, Sha256};
use spyd_core::{SpydError, SpydResult};
use spyd_storage::{BatchOperation, StorageEngine};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

struct GroupTransportAdapter {
    group_id: u64,
    inner: Arc<dyn GroupTransport>,
}

impl Transport for GroupTransportAdapter {
    fn send(&self, envelope: Envelope) -> Result<(), String> {
        self.inner.send(GroupEnvelope {
            group_id: self.group_id,
            configuration: envelope.configuration,
            message: envelope.message,
        })
    }
}

/// A [`Transport`] for one Raft group carried over a shared multiplexed
/// [`GroupTransport`], such as the mutual-TLS
/// [`NetworkTransport`](crate::network::NetworkTransport). Start a
/// [`Node`] for the group with it, then attach the node's mailbox to the
/// shared transport under the same `group_id` so inbound frames reach it.
pub fn group_transport(group_id: u64, inner: Arc<dyn GroupTransport>) -> Arc<dyn Transport> {
    Arc::new(GroupTransportAdapter { group_id, inner })
}

/// Derive a deterministic per-group cluster identifier so messages from one
/// Raft group can never satisfy another group's configuration check.
pub fn derive_group_cluster_id(base: [u8; 16], group_id: u64) -> [u8; 16] {
    let mut hasher = Sha256::new();
    hasher.update(base);
    hasher.update(group_id.to_le_bytes());
    let digest = hasher.finalize();
    let mut out = [0u8; 16];
    out.copy_from_slice(&digest[..16]);
    out
}

/// An independent Raft consensus group bound to one storage engine / shard.
pub struct ShardRaftGroup {
    pub group_id: u64,
    engine: Arc<StorageEngine>,
    node: parking_lot::Mutex<Option<Node>>,
    mailbox: Mailbox,
}

impl ShardRaftGroup {
    /// Storage engine replicated by this shard Raft group.
    pub fn engine(&self) -> &Arc<StorageEngine> {
        &self.engine
    }

    /// Mailbox for routing inbound Raft messages addressed to this group.
    pub fn mailbox(&self) -> Mailbox {
        self.mailbox.clone()
    }

    /// Current status snapshot of this shard Raft group.
    pub fn status(&self) -> Option<NodeStatus> {
        self.node.lock().as_ref().map(Node::status)
    }

    /// Trigger a Raft election campaign for this group.
    pub fn campaign(&self) -> SpydResult<()> {
        let guard = self.node.lock();
        let node = guard.as_ref().ok_or_else(|| {
            SpydError::InvalidArgument(format!("raft group {} stopped", self.group_id))
        })?;
        node.campaign()
    }

    /// Transfer leadership for this group to `target`.
    pub fn transfer_leadership(&self, target: u64) -> SpydResult<()> {
        let guard = self.node.lock();
        let node = guard.as_ref().ok_or_else(|| {
            SpydError::InvalidArgument(format!("raft group {} stopped", self.group_id))
        })?;
        node.transfer_leadership(target)
    }

    /// Add or remove a voter in this shard Raft group.
    pub fn change_voter(&self, target: u64, add: bool) -> SpydResult<()> {
        let guard = self.node.lock();
        let node = guard.as_ref().ok_or_else(|| {
            SpydError::InvalidArgument(format!("raft group {} stopped", self.group_id))
        })?;
        node.change_voter(target, add)
    }

    /// Compact committed/applied log entries up through `through_index`.
    pub fn compact_log(&self, through_index: Option<u64>) -> SpydResult<u64> {
        let guard = self.node.lock();
        let node = guard.as_ref().ok_or_else(|| {
            SpydError::InvalidArgument(format!("raft group {} stopped", self.group_id))
        })?;
        node.compact_log(through_index)
    }

    /// Linearizable quorum read barrier on this group.
    pub fn read_barrier(&self) -> SpydResult<u64> {
        self.engine.replication_read_barrier()
    }

    /// Commit storage operations through this shard group's Raft log.
    pub fn commit(
        &self,
        operations: &[BatchOperation],
        expected_term: Option<u64>,
    ) -> SpydResult<()> {
        if let Some(term) = expected_term {
            let _scope = self.engine.replication_term_scope(term);
            return self.engine.write_batch(operations);
        }
        self.engine.write_batch(operations)
    }

    /// Cleanly stop this shard Raft group worker.
    pub fn shutdown(&self) {
        if let Some(mut node) = self.node.lock().take() {
            node.shutdown();
        }
    }
}

impl Drop for ShardRaftGroup {
    fn drop(&mut self) {
        self.shutdown();
    }
}

/// Registry and lifecycle coordinator for Multi-Raft shard groups on one node.
pub struct MultiRaftEngine {
    node_id: u64,
    cluster_id: [u8; 16],
    base_dir: PathBuf,
    transport: Arc<dyn GroupTransport>,
    default_tick: Duration,
    default_election_ticks: usize,
    default_request_timeout: Duration,
    default_max_log_bytes: usize,
    groups: RwLock<HashMap<u64, Arc<ShardRaftGroup>>>,
}

impl MultiRaftEngine {
    /// Construct a Multi-Raft engine for `node_id` using a multiplexed `transport`.
    pub fn new(
        node_id: u64,
        cluster_id: [u8; 16],
        base_dir: impl Into<PathBuf>,
        transport: Arc<dyn GroupTransport>,
    ) -> Self {
        Self {
            node_id,
            cluster_id,
            base_dir: base_dir.into(),
            transport,
            default_tick: Duration::from_millis(50),
            default_election_ticks: 10,
            default_request_timeout: Duration::from_secs(3),
            default_max_log_bytes: 64 * 1024 * 1024,
            groups: RwLock::new(HashMap::new()),
        }
    }

    /// Override default Raft timings applied to newly created groups.
    pub fn with_timings(
        mut self,
        tick: Duration,
        election_ticks: usize,
        request_timeout: Duration,
        max_log_bytes: usize,
    ) -> Self {
        self.default_tick = tick;
        self.default_election_ticks = election_ticks;
        self.default_request_timeout = request_timeout;
        self.default_max_log_bytes = max_log_bytes;
        self
    }

    /// Base directory configured for this Multi-Raft instance.
    pub fn base_dir(&self) -> &PathBuf {
        &self.base_dir
    }

    /// Node identifier of this Multi-Raft instance.
    pub fn node_id(&self) -> u64 {
        self.node_id
    }

    /// Create and start an independent shard Raft group for `group_id`.
    pub fn create_group(
        &self,
        group_id: u64,
        voters: Vec<u64>,
        engine: Arc<StorageEngine>,
        config_overrides: Option<NodeConfig>,
    ) -> SpydResult<Arc<ShardRaftGroup>> {
        if group_id == 0 {
            return Err(SpydError::InvalidArgument(
                "shard raft group_id must be non-zero".to_owned(),
            ));
        }
        let mut cfg = match config_overrides {
            Some(c) => c,
            None => {
                let mut c = NodeConfig::new(
                    self.node_id,
                    derive_group_cluster_id(self.cluster_id, group_id),
                    voters,
                );
                c.tick = self.default_tick;
                c.election_ticks = self.default_election_ticks;
                c.request_timeout = self.default_request_timeout;
                c.max_log_bytes = self.default_max_log_bytes;
                c
            }
        };
        if cfg.cluster_id == [0; 16] {
            cfg.cluster_id = derive_group_cluster_id(self.cluster_id, group_id);
        }
        let mut groups = self.groups.write();
        if groups.contains_key(&group_id) {
            return Err(SpydError::InvalidArgument(format!(
                "raft group {group_id} already exists"
            )));
        }
        let adapter: Arc<dyn Transport> = Arc::new(GroupTransportAdapter {
            group_id,
            inner: Arc::clone(&self.transport),
        });
        let node = Node::start(cfg, &engine, adapter)?;
        let mailbox = node.mailbox();
        let group = Arc::new(ShardRaftGroup {
            group_id,
            engine,
            node: parking_lot::Mutex::new(Some(node)),
            mailbox,
        });
        groups.insert(group_id, Arc::clone(&group));
        Ok(group)
    }

    /// Remove and shut down a shard Raft group.
    pub fn remove_group(&self, group_id: u64) -> Option<Arc<ShardRaftGroup>> {
        let group = self.groups.write().remove(&group_id);
        if let Some(ref g) = group {
            g.shutdown();
        }
        group
    }

    /// Lookup a registered shard Raft group.
    pub fn group(&self, group_id: u64) -> Option<Arc<ShardRaftGroup>> {
        self.groups.read().get(&group_id).cloned()
    }

    /// Lookup the inbound mailbox for `group_id`.
    pub fn mailbox(&self, group_id: u64) -> Option<Mailbox> {
        self.groups.read().get(&group_id).map(|g| g.mailbox())
    }

    /// Route an inbound [`GroupEnvelope`] directly to its target shard group mailbox.
    pub fn route_envelope(&self, envelope: GroupEnvelope) -> SpydResult<()> {
        let mailbox = self.mailbox(envelope.group_id).ok_or_else(|| {
            SpydError::InvalidArgument(format!("unknown raft group {}", envelope.group_id))
        })?;
        mailbox.step(Envelope {
            configuration: envelope.configuration,
            message: envelope.message,
        })
    }

    /// Propose and commit operations through `group_id`.
    pub fn commit(
        &self,
        group_id: u64,
        operations: &[BatchOperation],
        expected_term: Option<u64>,
    ) -> SpydResult<()> {
        let group = self
            .group(group_id)
            .ok_or_else(|| SpydError::InvalidArgument(format!("unknown raft group {group_id}")))?;
        group.commit(operations, expected_term)
    }

    /// Perform a linearizable quorum read barrier on `group_id`.
    pub fn read_barrier(&self, group_id: u64) -> SpydResult<u64> {
        let group = self
            .group(group_id)
            .ok_or_else(|| SpydError::InvalidArgument(format!("unknown raft group {group_id}")))?;
        group.read_barrier()
    }

    /// Trigger an election campaign on `group_id`.
    pub fn campaign(&self, group_id: u64) -> SpydResult<()> {
        let group = self
            .group(group_id)
            .ok_or_else(|| SpydError::InvalidArgument(format!("unknown raft group {group_id}")))?;
        group.campaign()
    }

    /// Compact applied log entries on `group_id`.
    pub fn compact_log(&self, group_id: u64, through_index: Option<u64>) -> SpydResult<u64> {
        let group = self
            .group(group_id)
            .ok_or_else(|| SpydError::InvalidArgument(format!("unknown raft group {group_id}")))?;
        group.compact_log(through_index)
    }

    /// Snapshot status of `group_id`.
    pub fn status(&self, group_id: u64) -> Option<NodeStatus> {
        self.group(group_id).and_then(|g| g.status())
    }

    /// Status snapshots for all hosted shard groups, sorted by group identifier.
    pub fn all_statuses(&self) -> Vec<(u64, NodeStatus)> {
        let mut out: Vec<(u64, NodeStatus)> = self
            .groups
            .read()
            .iter()
            .filter_map(|(&id, g)| g.status().map(|st| (id, st)))
            .collect();
        out.sort_by_key(|(id, _)| *id);
        out
    }

    /// Request leadership transfer on `group_id`.
    pub fn transfer_leadership(&self, group_id: u64, target: u64) -> SpydResult<()> {
        let group = self
            .group(group_id)
            .ok_or_else(|| SpydError::InvalidArgument(format!("unknown raft group {group_id}")))?;
        group.transfer_leadership(target)
    }

    /// Add or remove a voter in `group_id`.
    pub fn change_voter(&self, group_id: u64, target: u64, add: bool) -> SpydResult<()> {
        let group = self
            .group(group_id)
            .ok_or_else(|| SpydError::InvalidArgument(format!("unknown raft group {group_id}")))?;
        group.change_voter(target, add)
    }

    /// Stop every hosted shard Raft group.
    pub fn shutdown(&self) {
        let drained: Vec<_> = self.groups.write().drain().map(|(_, g)| g).collect();
        for g in drained {
            g.shutdown();
        }
    }
}

impl Drop for MultiRaftEngine {
    fn drop(&mut self) {
        self.shutdown();
    }
}
