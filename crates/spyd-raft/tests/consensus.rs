//! Real durable stores with a fault-injecting, bounded in-process transport.
use parking_lot::Mutex;
use spyd_core::config::SpydConfig;
use spyd_raft::{Envelope, Mailbox, Node, NodeConfig, Transport};
use spyd_storage::{BatchOperation, StorageEngine};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tempfile::TempDir;

#[derive(Default)]
struct Network {
    endpoints: Mutex<HashMap<u64, Mailbox>>,
    blocked: Mutex<HashSet<(u64, u64)>>,
}
impl Transport for Network {
    fn send(&self, envelope: Envelope) -> Result<(), String> {
        let message = &envelope.message;
        if self.blocked.lock().contains(&(message.from, message.to)) {
            return Err("partition".to_owned());
        }
        let endpoint = self
            .endpoints
            .lock()
            .get(&message.to)
            .cloned()
            .ok_or("peer stopped")?;
        endpoint.step(envelope).map_err(|error| error.to_string())
    }
}
impl Network {
    fn isolate(&self, node: u64) {
        let mut blocked = self.blocked.lock();
        for peer in 1..=3 {
            if peer != node {
                blocked.insert((node, peer));
                blocked.insert((peer, node));
            }
        }
    }
}
fn config(path: &std::path::Path) -> SpydConfig {
    let mut config = SpydConfig::default();
    config.storage.data_dir = path.to_path_buf();
    config.buffer_pool.pool_size_pages = 128;
    config.memtable.max_size_bytes = 256 * 1024;
    config
}
fn node_config(id: u64) -> NodeConfig {
    let mut config = NodeConfig::new(id, [42; 16], vec![1, 2, 3]);
    config.tick = Duration::from_millis(20);
    config.election_ticks = 8;
    config.request_timeout = Duration::from_millis(700);
    config
}
fn until(message: &str, mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if condition() {
            return;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    panic!("timed out: {message}");
}
struct Cluster {
    network: Arc<Network>,
    nodes: Vec<Option<Node>>,
    engines: Vec<Option<StorageEngine>>,
    dirs: Vec<TempDir>,
}
impl Cluster {
    fn new() -> Self {
        Self::new_in(None)
    }
    fn new_in(root: Option<&std::path::Path>) -> Self {
        let mut cluster = Self {
            network: Arc::new(Network::default()),
            nodes: Vec::new(),
            engines: Vec::new(),
            dirs: (0..3)
                .map(|_| match root {
                    Some(root) => TempDir::new_in(root).unwrap(),
                    None => TempDir::new().unwrap(),
                })
                .collect(),
        };
        for index in 0..3 {
            let engine = StorageEngine::open(&config(cluster.dirs[index].path())).unwrap();
            let node = Node::start(
                node_config(index as u64 + 1),
                &engine,
                cluster.network.clone(),
            )
            .unwrap();
            cluster
                .network
                .endpoints
                .lock()
                .insert(index as u64 + 1, node.mailbox());
            cluster.engines.push(Some(engine));
            cluster.nodes.push(Some(node));
        }
        cluster.nodes[0].as_ref().unwrap().campaign().unwrap();
        cluster.leader_excluding(None);
        cluster
    }
    fn leader_excluding(&self, excluded: Option<usize>) -> usize {
        let mut leader = None;
        until("leader election", || {
            for (index, node) in self.nodes.iter().enumerate() {
                if Some(index) == excluded {
                    continue;
                }
                if let Some(node) = node {
                    let status = node.status();
                    assert!(
                        status.failure.is_none(),
                        "node {} failed: {:?}",
                        status.id,
                        status.failure
                    );
                    if status.is_leader
                        && self.engines[index]
                            .as_ref()
                            .unwrap()
                            .replication_read_barrier()
                            .is_ok()
                    {
                        leader = Some(index);
                        return true;
                    }
                }
            }
            false
        });
        leader.unwrap()
    }
    fn all_read(&self, key: &[u8], value: &[u8]) {
        until("replication apply", || {
            self.engines
                .iter()
                .flatten()
                .all(|engine| engine.get(key).unwrap().as_deref() == Some(value))
        });
    }
    fn restart_all(&mut self) {
        self.network.endpoints.lock().clear();
        for node in &mut self.nodes {
            node.take();
        }
        for engine in &mut self.engines {
            engine.take();
        }
        for index in 0..3 {
            let engine = StorageEngine::open(&config(self.dirs[index].path())).unwrap();
            assert!(engine.put(b"must-not-be-standalone", b"x").is_err());
            let node =
                Node::start(node_config(index as u64 + 1), &engine, self.network.clone()).unwrap();
            self.network
                .endpoints
                .lock()
                .insert(index as u64 + 1, node.mailbox());
            self.engines[index] = Some(engine);
            self.nodes[index] = Some(node);
        }
    }
}
impl Drop for Cluster {
    fn drop(&mut self) {
        self.network.endpoints.lock().clear();
        for node in &mut self.nodes {
            node.take();
        }
        for engine in &mut self.engines {
            engine.take();
        }
    }
}

#[test]
fn quorum_writes_fail_over_fence_the_old_leader_and_recover_after_restart() {
    let mut cluster = Cluster::new();
    let leader = cluster.leader_excluding(None);
    cluster.engines[leader]
        .as_ref()
        .unwrap()
        .write_batch(&[
            BatchOperation::Put {
                key: b"key".to_vec(),
                value: b"before".to_vec(),
            },
            BatchOperation::Put {
                key: b"other".to_vec(),
                value: b"atomic".to_vec(),
            },
        ])
        .unwrap();
    cluster.all_read(b"key", b"before");
    let follower = (leader + 1) % 3;
    assert!(
        cluster.engines[follower]
            .as_ref()
            .unwrap()
            .put(b"bad", b"follower")
            .is_err()
    );
    assert!(
        cluster.engines[follower]
            .as_ref()
            .unwrap()
            .replication_read_barrier()
            .is_err()
    );
    cluster.network.isolate(leader as u64 + 1);
    let replacement = cluster.leader_excluding(Some(leader));
    cluster.engines[replacement]
        .as_ref()
        .unwrap()
        .put(b"key", b"after")
        .unwrap();
    assert!(
        cluster.engines[leader]
            .as_ref()
            .unwrap()
            .put(b"bad", b"old-leader")
            .is_err()
    );
    assert!(
        cluster.engines[leader]
            .as_ref()
            .unwrap()
            .replication_read_barrier()
            .is_err()
    );
    cluster.network.blocked.lock().clear();
    cluster.all_read(b"key", b"after");
    assert!(
        cluster
            .engines
            .iter()
            .flatten()
            .all(|engine| engine.get(b"bad").unwrap().is_none())
    );
    let term = cluster
        .nodes
        .iter()
        .flatten()
        .map(|node| node.status().term)
        .max()
        .unwrap();
    cluster.restart_all();
    let leader = cluster.leader_excluding(None);
    assert!(cluster.nodes[leader].as_ref().unwrap().status().term >= term);
    cluster.engines[leader]
        .as_ref()
        .unwrap()
        .put(b"restarted", b"durable")
        .unwrap();
    cluster.all_read(b"key", b"after");
    cluster.all_read(b"other", b"atomic");
    cluster.all_read(b"restarted", b"durable");
}

#[test]
fn a_minority_never_acknowledges_or_applies_a_new_write() {
    let cluster = Cluster::new();
    let leader = cluster.leader_excluding(None);
    cluster.network.isolate(leader as u64 + 1);
    let result = cluster.engines[leader]
        .as_ref()
        .unwrap()
        .put(b"minority", b"uncommitted");
    assert!(result.is_err());
    assert!(
        cluster.engines[leader]
            .as_ref()
            .unwrap()
            .get(b"minority")
            .unwrap()
            .is_none()
    );
    assert!(
        cluster.engines[leader]
            .as_ref()
            .unwrap()
            .replication_read_barrier()
            .is_err()
    );
}

#[test]
fn bootstrap_and_persisted_configuration_mismatches_are_refused() {
    let dir = TempDir::new().unwrap();
    let engine = StorageEngine::open(&config(dir.path())).unwrap();
    engine.put(b"preexisting", b"different").unwrap();
    let network = Arc::new(Network::default());
    assert!(Node::start(node_config(1), &engine, network.clone()).is_err());
    let digest = spyd_raft::state_digest(&engine).unwrap();
    let mut settings = node_config(1);
    settings.bootstrap_digest = Some(digest);
    let node = Node::start(settings.clone(), &engine, network.clone()).unwrap();
    drop(node);
    drop(engine);
    let engine = StorageEngine::open(&config(dir.path())).unwrap();
    settings.cluster_id = [43; 16];
    assert!(Node::start(settings, &engine, network.clone()).is_err());
    assert!(engine.put(b"still-fenced", b"x").is_err());
}

#[test]
fn replay_verifies_log_chunk_hashes_and_never_skips_corruption() {
    let mut cluster = Cluster::new();
    let leader = cluster.leader_excluding(None);
    cluster.engines[leader]
        .as_ref()
        .unwrap()
        .put(b"key", b"value")
        .unwrap();
    cluster.all_read(b"key", b"value");
    cluster.network.endpoints.lock().clear();
    for node in &mut cluster.nodes {
        node.take();
    }
    let engine = cluster.engines[leader].as_ref().unwrap();
    let apply = engine.replica_apply_handle().unwrap();
    let mut header_key = vec![0x7B, 0x10];
    header_key.extend_from_slice(&1u64.to_be_bytes());
    let header = apply.get(&header_key).unwrap().unwrap();
    let mut chunk_key = vec![0x7B, 0x11];
    chunk_key.extend_from_slice(&header[..32]);
    chunk_key.extend_from_slice(&0u32.to_be_bytes());
    let mut damaged = apply.get(&chunk_key).unwrap().unwrap();
    damaged[0] ^= 1;
    apply
        .persist_metadata(&[BatchOperation::Put {
            key: chunk_key,
            value: damaged,
        }])
        .unwrap();
    drop(apply);
    let engine = cluster.engines[leader].take().unwrap();
    assert!(
        Node::start(
            node_config(leader as u64 + 1),
            &engine,
            cluster.network.clone()
        )
        .is_err()
    );
}

#[cfg(all(feature = "failpoints", unix))]
#[test]
fn committed_batches_recover_across_process_death_at_apply_boundaries() {
    const TEST: &str = "committed_batches_recover_across_process_death_at_apply_boundaries";
    if let Some(root) = std::env::var_os("SPYD_RAFT_CRASH_ROOT") {
        let cluster = Cluster::new_in(Some(std::path::Path::new(&root)));
        let paths = cluster
            .dirs
            .iter()
            .map(|dir| dir.path().display().to_string())
            .collect::<Vec<_>>()
            .join("\n");
        std::fs::write(std::path::Path::new(&root).join("nodes.txt"), paths).unwrap();
        let leader = cluster.leader_excluding(None);
        let point = std::env::var("SPYD_RAFT_CRASH_POINT").unwrap();
        // SAFETY: this subprocess owns the variable; workers only read it.
        unsafe {
            std::env::set_var("SPYD_RAFT_FAILPOINT", point);
        }
        let _ = cluster.engines[leader].as_ref().unwrap().write_batch(&[
            BatchOperation::Put {
                key: b"crash-one".to_vec(),
                value: b"committed".to_vec(),
            },
            BatchOperation::Put {
                key: b"crash-two".to_vec(),
                value: b"committed".to_vec(),
            },
        ]);
        panic!("the apply failpoint did not abort");
    }
    for point in ["before-consensus-apply", "after-consensus-apply"] {
        let root = TempDir::new().unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", TEST, "--test-threads=1"])
            .env("SPYD_RAFT_CRASH_ROOT", root.path())
            .env("SPYD_RAFT_CRASH_POINT", point)
            .output()
            .unwrap();
        use std::os::unix::process::ExitStatusExt;
        assert_eq!(
            output.status.signal(),
            Some(6),
            "{point}: {}",
            String::from_utf8_lossy(&output.stdout)
        );
        let paths = std::fs::read_to_string(root.path().join("nodes.txt")).unwrap();
        let network = Arc::new(Network::default());
        let mut nodes = Vec::new();
        let mut engines = Vec::new();
        for (index, path) in paths.lines().enumerate() {
            let engine = StorageEngine::open(&config(std::path::Path::new(path))).unwrap();
            let node =
                Node::start(node_config(index as u64 + 1), &engine, network.clone()).unwrap();
            network
                .endpoints
                .lock()
                .insert(index as u64 + 1, node.mailbox());
            nodes.push(node);
            engines.push(engine);
        }
        nodes[0].campaign().unwrap();
        until("committed data after abrupt restart", || {
            engines.iter().all(|engine| {
                engine.get(b"crash-one").unwrap().as_deref() == Some(b"committed")
                    && engine.get(b"crash-two").unwrap().as_deref() == Some(b"committed")
            })
        });
        // A second restart must not apply an entry twice or regress its index.
        let applied: Vec<_> = nodes.iter().map(|node| node.status().applied).collect();
        drop(nodes);
        drop(engines);
        for (index, path) in paths.lines().enumerate() {
            let engine = StorageEngine::open(&config(std::path::Path::new(path))).unwrap();
            assert!(
                engine
                    .replica_apply_handle()
                    .unwrap()
                    .applied_index()
                    .unwrap()
                    >= applied[index]
            );
            assert_eq!(
                engine.get(b"crash-one").unwrap().as_deref(),
                Some(b"committed".as_slice())
            );
            assert_eq!(
                engine.get(b"crash-two").unwrap().as_deref(),
                Some(b"committed".as_slice())
            );
        }
    }
}

#[test]
fn consensus_log_and_applied_data_share_storage_encryption() {
    use std::io::Write;
    let root = TempDir::new().unwrap();
    let key = root.path().join("key");
    let mut options = std::fs::OpenOptions::new();
    options.create_new(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(&key).unwrap().write_all(&[0x53; 32]).unwrap();
    let data = root.path().join("data");
    let mut configuration = config(&data);
    configuration.storage.encryption_key_path = Some(key);
    let engine = StorageEngine::open(&configuration).unwrap();
    let mut settings = node_config(1);
    settings.voters = vec![1];
    let network = Arc::new(Network::default());
    let node = Node::start(settings.clone(), &engine, network.clone()).unwrap();
    node.campaign().unwrap();
    until("encrypted singleton leadership", || {
        node.status().is_leader && engine.replication_read_barrier().is_ok()
    });
    let secret = b"consensus-private-payload-should-never-be-plaintext-on-disk";
    engine.put(b"secret", secret).unwrap();
    drop(node);
    engine.flush().unwrap();
    drop(engine);
    let mut paths = vec![data.clone()];
    while let Some(path) = paths.pop() {
        for entry in std::fs::read_dir(path).unwrap() {
            let entry = entry.unwrap();
            if entry.file_type().unwrap().is_dir() {
                paths.push(entry.path());
            } else {
                let bytes = std::fs::read(entry.path()).unwrap();
                assert!(
                    !bytes.windows(secret.len()).any(|window| window == secret),
                    "plaintext in {}",
                    entry.path().display()
                );
            }
        }
    }
    let engine = StorageEngine::open(&configuration).unwrap();
    let node = Node::start(settings, &engine, network).unwrap();
    node.campaign().unwrap();
    until("reopened singleton", || {
        node.status().is_leader && engine.replication_read_barrier().is_ok()
    });
    assert_eq!(
        engine.get(b"secret").unwrap().as_deref(),
        Some(secret.as_slice())
    );
}

#[test]
fn writes_planned_under_an_older_term_are_rejected_after_re_election() {
    let cluster = Cluster::new();
    let original = cluster.leader_excluding(None);
    let engine = cluster.engines[original].as_ref().unwrap();
    let old_term = engine.replication_read_barrier().unwrap();
    cluster.network.isolate(original as u64 + 1);
    let replacement = cluster.leader_excluding(Some(original));
    cluster.engines[replacement]
        .as_ref()
        .unwrap()
        .put(b"latest", b"preserved")
        .unwrap();
    cluster.network.blocked.lock().clear();
    cluster.all_read(b"latest", b"preserved");
    cluster.nodes[replacement]
        .as_ref()
        .unwrap()
        .transfer_leadership(original as u64 + 1)
        .unwrap();
    until("leadership transferred back", || {
        cluster.nodes[original].as_ref().unwrap().status().is_leader
            && engine.replication_read_barrier().is_ok()
    });
    assert!(engine.replication_read_barrier().unwrap() > old_term);
    let scope = engine.replication_term_scope(old_term);
    assert!(engine.put(b"stale", b"must-not-commit").is_err());
    drop(scope);
    engine.put(b"fresh", b"allowed").unwrap();
    cluster.all_read(b"fresh", b"allowed");
    assert!(engine.get(b"stale").unwrap().is_none());
}

#[test]
fn a_membership_change_commits_and_the_durable_configuration_keeps_it() {
    let mut cluster = Cluster::new();
    let leader = cluster.leader_excluding(None);
    let leader_id = leader as u64 + 1;
    // Remove a follower, not the leader: a leader cannot commit its own removal
    // without an election in the middle of the change.
    let removed = (leader + 1) % 3;
    let removed_id = removed as u64 + 1;
    let expected: Vec<u64> = (1..=3u64).filter(|id| *id != removed_id).collect();
    {
        let node = cluster.nodes[leader].as_ref().unwrap();
        assert_eq!(node.voters(), vec![1, 2, 3], "the configured membership");
        node.change_voter(removed_id, false).unwrap();
    }
    until("the removal commits", || {
        cluster.nodes[leader].as_ref().unwrap().voters() == expected
    });

    // The cluster still commits under the new configuration, and the write
    // reaches the voters that remain.
    cluster.engines[leader]
        .as_ref()
        .unwrap()
        .put(b"after-removal", b"kept")
        .unwrap();
    until("the write applies on the remaining voters", || {
        cluster
            .engines
            .iter()
            .enumerate()
            .filter(|(index, _)| *index != removed)
            .all(|(_, engine)| {
                engine
                    .as_ref()
                    .unwrap()
                    .get(b"after-removal")
                    .unwrap()
                    .as_deref()
                    == Some(b"kept")
            })
    });

    // The durable configuration is what a restart reads, not the bootstrap
    // list: this node is started with `[1, 2, 3]` again and must still report
    // the membership the cluster actually agreed on.
    cluster.network.endpoints.lock().remove(&leader_id);
    cluster.nodes[leader].take();
    cluster.engines[leader].take();
    let engine = StorageEngine::open(&config(cluster.dirs[leader].path())).unwrap();
    let node = Node::start(
        leader_id_config(leader_id),
        &engine,
        cluster.network.clone(),
    )
    .unwrap();
    assert_eq!(
        node.voters(),
        expected,
        "a restart reads the committed membership, not the bootstrap list"
    );
    cluster
        .network
        .endpoints
        .lock()
        .insert(leader_id, node.mailbox());
    cluster.engines[leader] = Some(engine);
    cluster.nodes[leader] = Some(node);

    // And the node that was removed can be added back, which is the other
    // direction of the same decision. A restarted node is not the leader — it
    // has to win an election again — so the change is issued to whoever leads
    // now, which is what a client of a real cluster does too.
    let current = cluster.leader_excluding(None);
    cluster.nodes[current]
        .as_ref()
        .unwrap()
        .change_voter(removed_id, true)
        .unwrap();
    until("the addition commits", || {
        cluster.nodes[current].as_ref().unwrap().voters() == vec![1, 2, 3]
    });
}

/// The configuration a restart is given, which still names all three voters.
fn leader_id_config(id: u64) -> NodeConfig {
    let mut config = NodeConfig::new(id, [42; 16], vec![1, 2, 3]);
    config.tick = Duration::from_millis(20);
    config.election_ticks = 8;
    config.request_timeout = Duration::from_millis(700);
    config
}

#[test]
fn a_membership_change_that_would_break_the_cluster_is_refused() {
    let cluster = Cluster::new();
    let leader = cluster.leader_excluding(None);
    let node = cluster.nodes[leader].as_ref().unwrap();
    assert!(
        node.change_voter(0, true).is_err(),
        "zero is not a node identifier"
    );
    assert!(
        node.change_voter(1, true).is_err(),
        "a node that is already a voter cannot be added again"
    );
    assert!(
        node.change_voter(9, false).is_err(),
        "a node that is not a voter cannot be removed"
    );
    assert!(
        node.voters() == vec![1, 2, 3],
        "a refused change leaves the membership alone"
    );
}
