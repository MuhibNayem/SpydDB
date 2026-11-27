//! Chaos, partition, snapshot compaction, pipelined load, and Multi-Raft
//! shard isolation qualification tests for `spyd-raft`.

use parking_lot::Mutex;
use rcgen::{CertificateParams, KeyPair};
use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
use spyd_core::config::SpydConfig;
use spyd_raft::multiraft::MultiRaftEngine;
use spyd_raft::network::{NetworkConfig, NetworkTransport, Peer, TlsIdentity, certificate_pin};
use spyd_raft::{Envelope, GroupEnvelope, GroupTransport, Mailbox, Node, NodeConfig, Transport};
use spyd_storage::{BatchOperation, StorageEngine};
use std::cmp::Ordering as CmpOrdering;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::net::TcpListener;
use std::sync::{
    Arc, Condvar,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};
use tempfile::TempDir;

#[derive(Clone)]
struct DelayedFrame {
    deliver_at: Instant,
    seq: u64,
    envelope: GroupEnvelope,
}

impl PartialEq for DelayedFrame {
    fn eq(&self, other: &Self) -> bool {
        self.deliver_at == other.deliver_at && self.seq == other.seq
    }
}
impl Eq for DelayedFrame {}
impl PartialOrd for DelayedFrame {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}
impl Ord for DelayedFrame {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        other
            .deliver_at
            .cmp(&self.deliver_at)
            .then_with(|| other.seq.cmp(&self.seq))
    }
}

struct ChaosState {
    blocked: HashSet<(u64, u64)>,
    drop_pct: u8,
    max_delay_ms: u64,
    rng: u64,
    delivered: u64,
    dropped: u64,
}

impl Default for ChaosState {
    fn default() -> Self {
        Self {
            blocked: HashSet::new(),
            drop_pct: 0,
            max_delay_ms: 0,
            rng: 0x9E37_79B9_7F4A_7C15,
            delivered: 0,
            dropped: 0,
        }
    }
}

impl ChaosState {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.rng;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.rng = x;
        x
    }
}

struct DelayQueue {
    heap: std::sync::Mutex<BinaryHeap<DelayedFrame>>,
    wake: Condvar,
}

/// Fault-injecting transport supporting directional network partitions,
/// probabilistic packet drops, and bounded out-of-order delayed delivery
/// across both single-group (`Transport`) and Multi-Raft (`GroupTransport`).
struct ChaosTransport {
    endpoints: Mutex<HashMap<(u64, u64), Mailbox>>,
    chaos: Mutex<ChaosState>,
    delays: Arc<DelayQueue>,
    stop: Arc<AtomicBool>,
    worker: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl ChaosTransport {
    fn new() -> Arc<Self> {
        let stop = Arc::new(AtomicBool::new(false));
        let delays = Arc::new(DelayQueue {
            heap: std::sync::Mutex::new(BinaryHeap::new()),
            wake: Condvar::new(),
        });
        let transport = Arc::new(Self {
            endpoints: Mutex::new(HashMap::new()),
            chaos: Mutex::new(ChaosState::default()),
            delays: Arc::clone(&delays),
            stop: Arc::clone(&stop),
            worker: Mutex::new(None),
        });
        let weak = Arc::downgrade(&transport);
        let worker_delays = Arc::clone(&delays);
        let worker_stop = Arc::clone(&stop);
        let handle = std::thread::Builder::new()
            .name("spyddb-chaos-net".to_owned())
            .spawn(move || {
                let mut guard = worker_delays.heap.lock().unwrap();
                while !worker_stop.load(Ordering::Acquire) {
                    let now = Instant::now();
                    if let Some(top) = guard.peek() {
                        if top.deliver_at <= now {
                            let item = guard.pop().unwrap();
                            drop(guard);
                            if let Some(t) = weak.upgrade() {
                                let mb = t
                                    .endpoints
                                    .lock()
                                    .get(&(item.envelope.message.to, item.envelope.group_id))
                                    .cloned();
                                if let Some(mb) = mb {
                                    let _ = mb.step(Envelope {
                                        configuration: item.envelope.configuration,
                                        message: item.envelope.message,
                                    });
                                }
                            }
                            guard = worker_delays.heap.lock().unwrap();
                            continue;
                        }
                        let wait = top.deliver_at.saturating_duration_since(now);
                        let (g, _) = worker_delays.wake.wait_timeout(guard, wait).unwrap();
                        guard = g;
                    } else {
                        guard = worker_delays.wake.wait(guard).unwrap();
                    }
                }
            })
            .unwrap();
        *transport.worker.lock() = Some(handle);
        transport
    }

    fn stats(&self) -> (u64, u64) {
        let st = self.chaos.lock();
        (st.delivered, st.dropped)
    }

    fn register(&self, node_id: u64, group_id: u64, mailbox: Mailbox) {
        self.endpoints.lock().insert((node_id, group_id), mailbox);
    }

    fn unregister(&self, node_id: u64, group_id: u64) {
        self.endpoints.lock().remove(&(node_id, group_id));
    }

    fn isolate(&self, node: u64, peers: &[u64]) {
        let mut st = self.chaos.lock();
        for &p in peers {
            if p != node {
                st.blocked.insert((node, p));
                st.blocked.insert((p, node));
            }
        }
    }

    fn heal(&self) {
        let mut st = self.chaos.lock();
        st.blocked.clear();
        st.drop_pct = 0;
        st.max_delay_ms = 0;
    }

    fn set_faults(&self, drop_pct: u8, max_delay_ms: u64) {
        let mut st = self.chaos.lock();
        st.drop_pct = drop_pct.min(100);
        st.max_delay_ms = max_delay_ms;
    }

    fn dispatch(&self, envelope: GroupEnvelope) -> Result<(), String> {
        let to = envelope.message.to;
        let from = envelope.message.from;
        let delay_ms;
        let seq;
        {
            let mut st = self.chaos.lock();
            if st.blocked.contains(&(from, to)) {
                st.dropped += 1;
                return Err("partition".to_owned());
            }
            if st.drop_pct > 0 && (st.next_u64() % 100) < u64::from(st.drop_pct) {
                st.dropped += 1;
                return Err("chaos packet drop".to_owned());
            }
            delay_ms = if st.max_delay_ms > 0 {
                st.next_u64() % (st.max_delay_ms + 1)
            } else {
                0
            };
            st.delivered += 1;
            seq = st.next_u64();
        }
        if delay_ms > 0 {
            let mut heap = self.delays.heap.lock().unwrap();
            heap.push(DelayedFrame {
                deliver_at: Instant::now() + Duration::from_millis(delay_ms),
                seq,
                envelope,
            });
            self.delays.wake.notify_one();
            return Ok(());
        }
        let endpoint = self
            .endpoints
            .lock()
            .get(&(to, envelope.group_id))
            .cloned()
            .ok_or("peer stopped")?;
        endpoint
            .step(Envelope {
                configuration: envelope.configuration,
                message: envelope.message,
            })
            .map_err(|e| e.to_string())
    }
}

impl Drop for ChaosTransport {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.delays.wake.notify_all();
        if let Some(h) = self.worker.lock().take() {
            let _ = h.join();
        }
    }
}

impl Transport for ChaosTransport {
    fn send(&self, envelope: Envelope) -> Result<(), String> {
        self.dispatch(GroupEnvelope {
            group_id: 0,
            configuration: envelope.configuration,
            message: envelope.message,
        })
    }
}

impl GroupTransport for ChaosTransport {
    fn send(&self, envelope: GroupEnvelope) -> Result<(), String> {
        self.dispatch(envelope)
    }
}

fn engine_cfg(path: &std::path::Path) -> SpydConfig {
    let mut config = SpydConfig::default();
    config.storage.data_dir = path.to_path_buf();
    config.buffer_pool.pool_size_pages = 128;
    config.memtable.max_size_bytes = 256 * 1024;
    config
}

fn node_cfg(id: u64, cluster_id: [u8; 16]) -> NodeConfig {
    let mut cfg = NodeConfig::new(id, cluster_id, vec![1, 2, 3]);
    cfg.tick = Duration::from_millis(20);
    cfg.election_ticks = 8;
    cfg.request_timeout = Duration::from_millis(900);
    cfg
}

type ChaosCluster = (
    Vec<TempDir>,
    Arc<ChaosTransport>,
    Vec<Option<StorageEngine>>,
    Vec<Option<Node>>,
);

fn start_chaos_cluster(cluster_id: [u8; 16]) -> ChaosCluster {
    let dirs: Vec<_> = (0..3).map(|_| TempDir::new().unwrap()).collect();
    let net = ChaosTransport::new();
    let mut engines = Vec::with_capacity(3);
    let mut nodes = Vec::with_capacity(3);
    for (i, dir) in dirs.iter().enumerate() {
        let eng = StorageEngine::open(&engine_cfg(dir.path())).unwrap();
        let node = Node::start(node_cfg(i as u64 + 1, cluster_id), &eng, net.clone()).unwrap();
        net.register(i as u64 + 1, 0, node.mailbox());
        engines.push(Some(eng));
        nodes.push(Some(node));
    }
    nodes[0].as_ref().unwrap().campaign().unwrap();
    (dirs, net, engines, nodes)
}

fn until(label: &str, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        if cond() {
            return;
        }
        std::thread::sleep(Duration::from_millis(8));
    }
    panic!("timed out waiting for: {label}");
}

fn wait_leader(
    nodes: &[Option<Node>],
    engines: &[Option<StorageEngine>],
    excluded: Option<usize>,
) -> usize {
    let mut chosen = None;
    until("leader election with read barrier", || {
        for (i, n) in nodes.iter().enumerate() {
            if Some(i) == excluded {
                continue;
            }
            if let (Some(node), Some(eng)) = (n.as_ref(), engines[i].as_ref()) {
                let st = node.status();
                assert!(
                    st.failure.is_none(),
                    "node {} failed: {:?}",
                    st.id,
                    st.failure
                );
                if st.is_leader && eng.replication_read_barrier().is_ok() {
                    chosen = Some(i);
                    return true;
                }
            }
        }
        false
    });
    chosen.unwrap()
}

fn digests_match(engines: &[&StorageEngine]) -> bool {
    let Some((first, rest)) = engines.split_first() else {
        return true;
    };
    let Ok(expected) = spyd_raft::state_digest(first) else {
        return false;
    };
    rest.iter()
        .all(|e| spyd_raft::state_digest(e).is_ok_and(|d| d == expected))
}

#[test]
fn raft_partition_fences_stale_leader_and_converges_after_heal() {
    let (_dirs, net, engines, nodes) = start_chaos_cluster([71; 16]);
    let old_leader = wait_leader(&nodes, &engines, None);
    let old_term = engines[old_leader]
        .as_ref()
        .unwrap()
        .replication_read_barrier()
        .unwrap();

    for i in 1..=3 {
        engines[old_leader]
            .as_ref()
            .unwrap()
            .put(format!("pre-{i}").as_bytes(), format!("v{i}").as_bytes())
            .unwrap();
    }
    until("initial convergence", || {
        let refs: Vec<_> = engines.iter().flatten().collect();
        digests_match(&refs)
    });

    net.isolate(old_leader as u64 + 1, &[1, 2, 3]);
    let new_leader = wait_leader(&nodes, &engines, Some(old_leader));
    assert_ne!(old_leader, new_leader);

    // Minority old leader refuses both linearizable reads and writes.
    assert!(
        engines[old_leader]
            .as_ref()
            .unwrap()
            .put(b"stale-write", b"rejected")
            .is_err()
    );
    assert!(
        engines[old_leader]
            .as_ref()
            .unwrap()
            .replication_read_barrier()
            .is_err()
    );

    // Majority side advances term and commits safely.
    for i in 1..=5 {
        engines[new_leader]
            .as_ref()
            .unwrap()
            .put(
                format!("maj-{i}").as_bytes(),
                format!("committed-{i}").as_bytes(),
            )
            .unwrap();
    }
    engines[new_leader]
        .as_ref()
        .unwrap()
        .put(b"pre-1", b"overwritten")
        .unwrap();

    net.heal();
    until("convergence across all 3 engines after heal", || {
        let refs: Vec<_> = engines.iter().flatten().collect();
        digests_match(&refs)
    });
    let healed_term = engines[new_leader]
        .as_ref()
        .unwrap()
        .replication_read_barrier()
        .unwrap();
    assert!(healed_term > old_term);
    for eng in engines.iter().flatten() {
        assert_eq!(
            eng.get(b"pre-1").unwrap().as_deref(),
            Some(b"overwritten".as_slice())
        );
        assert!(eng.get(b"stale-write").unwrap().is_none());
    }
}

#[test]
fn raft_crash_restart_and_snapshot_catchup_under_faults() {
    let (dirs, net, mut engines, mut nodes) = start_chaos_cluster([72; 16]);
    let mut leader = wait_leader(&nodes, &engines, None);

    // Inject moderate packet drops & micro-delays across replication.
    net.set_faults(15, 4);
    for i in 1..=5 {
        engines[leader]
            .as_ref()
            .unwrap()
            .put(format!("seed-{i}").as_bytes(), format!("s{i}").as_bytes())
            .unwrap();
    }
    until("initial faulted convergence", || {
        let refs: Vec<_> = engines.iter().flatten().collect();
        digests_match(&refs)
    });

    // Crash/stop a follower completely.
    let crashed = (leader + 1) % 3;
    let crashed_id = crashed as u64 + 1;
    net.unregister(crashed_id, 0);
    nodes[crashed].take();
    engines[crashed].take();

    // Leader commits 20 more entries under fault injection on remaining quorum.
    for i in 1..=20 {
        leader = wait_leader(&nodes, &engines, Some(crashed));
        engines[leader]
            .as_ref()
            .unwrap()
            .put(
                format!("post-{i}").as_bytes(),
                format!("value-{i:04}").as_bytes(),
            )
            .unwrap();
    }

    // Compact log completely on leader so crashed follower MUST receive a snapshot.
    net.heal();
    let (delivered, dropped) = net.stats();
    assert!(
        delivered > 0 && dropped > 0,
        "fault injection should exercise drops: delivered={delivered}, dropped={dropped}"
    );
    let leader_node = nodes[leader].as_ref().unwrap();
    let floor = leader_node.compact_log(None).unwrap();
    assert!(floor >= 20, "compacted floor was {floor}");

    // Reopen crashed follower from disk and rejoin.
    let reopened = StorageEngine::open(&engine_cfg(dirs[crashed].path())).unwrap();
    let restarted = Node::start(node_cfg(crashed_id, [72; 16]), &reopened, net.clone()).unwrap();
    net.register(crashed_id, 0, restarted.mailbox());
    engines[crashed] = Some(reopened);
    nodes[crashed] = Some(restarted);

    until("follower catches up via snapshot", || {
        let refs: Vec<_> = engines.iter().flatten().collect();
        digests_match(&refs)
    });

    // Post-snapshot appends continue cleanly.
    leader = wait_leader(&nodes, &engines, None);
    engines[leader]
        .as_ref()
        .unwrap()
        .put(b"after-snap", b"live")
        .unwrap();
    until("post-snapshot convergence", || {
        let refs: Vec<_> = engines.iter().flatten().collect();
        digests_match(&refs)
    });
    assert_eq!(
        engines[crashed]
            .as_ref()
            .unwrap()
            .get(b"after-snap")
            .unwrap()
            .as_deref(),
        Some(b"live".as_slice())
    );
}

#[test]
fn multiraft_shard_group_isolation_and_independent_failover() {
    let dirs: Vec<_> = (0..3).map(|_| TempDir::new().unwrap()).collect();
    let net = ChaosTransport::new();
    let net_group: Arc<dyn GroupTransport> = net.clone();
    let cluster_engines: Vec<MultiRaftEngine> = dirs
        .iter()
        .enumerate()
        .map(|(i, d)| {
            MultiRaftEngine::new(
                i as u64 + 1,
                [81; 16],
                d.path().to_path_buf(),
                Arc::clone(&net_group),
            )
            .with_timings(
                Duration::from_millis(20),
                8,
                Duration::from_millis(900),
                16 * 1024 * 1024,
            )
        })
        .collect();

    let mut group_engines: HashMap<(usize, u64), Arc<StorageEngine>> = HashMap::new();
    let group_ids = [1u64, 2, 3, 4];
    for &gid in &group_ids {
        for (i, mr) in cluster_engines.iter().enumerate() {
            let sub_dir = dirs[i].path().join(format!("shard-{gid}"));
            std::fs::create_dir_all(&sub_dir).unwrap();
            let eng = Arc::new(StorageEngine::open(&engine_cfg(&sub_dir)).unwrap());
            let grp = mr
                .create_group(gid, vec![1, 2, 3], Arc::clone(&eng), None)
                .unwrap();
            net.register(i as u64 + 1, gid, grp.mailbox());
            group_engines.insert((i, gid), eng);
        }
        // Campaign node 1 for group 1, node 2 for groups 2..4 so groups have spread leaders.
        let starter = if gid == 1 { 0 } else { 1 };
        cluster_engines[starter].campaign(gid).unwrap();
    }

    // Ensure group 1 leads on node 1 and groups 2..=4 lead on node 2 or 3.
    let leader_of = |gid: u64, excluded: Option<usize>| -> usize {
        let mut found = None;
        until("multiraft group leader", || {
            for (i, mr) in cluster_engines.iter().enumerate() {
                if Some(i) == excluded {
                    continue;
                }
                if mr.status(gid).is_some_and(|st| st.is_leader) && mr.read_barrier(gid).is_ok() {
                    found = Some(i);
                    return true;
                }
            }
            false
        });
        found.unwrap()
    };

    for &gid in &group_ids {
        let mut cur = leader_of(gid, None);
        let desired = if gid == 1 { 1u64 } else { 2u64 };
        if (cur as u64 + 1) != desired {
            cluster_engines[cur]
                .transfer_leadership(gid, desired)
                .unwrap();
            until("leadership transfer", || {
                cluster_engines[(desired - 1) as usize]
                    .status(gid)
                    .is_some_and(|s| s.is_leader)
                    && cluster_engines[(desired - 1) as usize]
                        .read_barrier(gid)
                        .is_ok()
            });
            cur = (desired - 1) as usize;
        }
        cluster_engines[cur]
            .commit(
                gid,
                &[BatchOperation::Put {
                    key: format!("g{gid}-k0").into_bytes(),
                    value: b"v0".to_vec(),
                }],
                None,
            )
            .unwrap();
    }

    // Isolate node 1: Group 1 loses its leader and must fail over independently,
    // while Groups 2, 3, and 4 on node 2 continue committing immediately.
    net.isolate(1, &[1, 2, 3]);
    assert!(
        cluster_engines[0]
            .commit(
                1,
                &[BatchOperation::Put {
                    key: b"isolated".to_vec(),
                    value: b"nope".to_vec(),
                }],
                None
            )
            .is_err()
    );

    for gid in [2u64, 3, 4] {
        cluster_engines[1]
            .commit(
                gid,
                &[BatchOperation::Put {
                    key: format!("g{gid}-k1").into_bytes(),
                    value: b"while-g1-down".to_vec(),
                }],
                None,
            )
            .unwrap();
    }

    let g1_replacement = leader_of(1, Some(0));
    assert_ne!(g1_replacement, 0);
    cluster_engines[g1_replacement]
        .commit(
            1,
            &[BatchOperation::Put {
                key: b"g1-k1".to_vec(),
                value: b"failover-ok".to_vec(),
            }],
            None,
        )
        .unwrap();

    net.heal();
    for &gid in &group_ids {
        let l = leader_of(gid, None);
        cluster_engines[l]
            .commit(
                gid,
                &[BatchOperation::Put {
                    key: format!("g{gid}-k2").into_bytes(),
                    value: b"healed".to_vec(),
                }],
                None,
            )
            .unwrap();
        until("multiraft group convergence", || {
            let e0 = group_engines.get(&(0, gid)).unwrap().as_ref();
            let e1 = group_engines.get(&(1, gid)).unwrap().as_ref();
            let e2 = group_engines.get(&(2, gid)).unwrap().as_ref();
            digests_match(&[e0, e1, e2])
        });
    }
    for mr in &cluster_engines {
        mr.shutdown();
    }
}

#[test]
fn raft_pipelined_concurrent_load_soak() {
    let (_dirs, _net, engines, nodes) = start_chaos_cluster([73; 16]);
    let leader = wait_leader(&nodes, &engines, None);
    let leader_eng = engines[leader].as_ref().unwrap();

    // 8 concurrent writers * 20 commits = 160 writes coalesced through pipelining,
    // plus 4 concurrent linearizable readers running read_barrier simultaneously.
    std::thread::scope(|scope| {
        let mut writers = Vec::new();
        for w in 0..8usize {
            writers.push(scope.spawn(move || {
                for j in 0..20usize {
                    let key = format!("pipe-{w:02}-{j:02}");
                    let val = format!("val-{w:02}-{j:02}");
                    leader_eng.put(key.as_bytes(), val.as_bytes()).unwrap();
                }
            }));
        }
        let mut readers = Vec::new();
        for _ in 0..4 {
            readers.push(scope.spawn(move || {
                for _ in 0..25 {
                    let term = leader_eng.replication_read_barrier().unwrap();
                    assert!(term >= 1);
                    std::thread::sleep(Duration::from_millis(2));
                }
            }));
        }
        for w in writers {
            w.join().unwrap();
        }
        for r in readers {
            r.join().unwrap();
        }
    });

    until("all 160 pipelined writes replicated", || {
        let refs: Vec<_> = engines.iter().flatten().collect();
        digests_match(&refs)
    });
    for w in 0..8usize {
        for j in 0..20usize {
            let key = format!("pipe-{w:02}-{j:02}");
            let expected = format!("val-{w:02}-{j:02}");
            for eng in engines.iter().flatten() {
                assert_eq!(
                    eng.get(key.as_bytes()).unwrap().as_deref(),
                    Some(expected.as_bytes())
                );
            }
        }
    }
}

#[test]
fn multiraft_over_mtls_network_transport_commits_independently() {
    let ca_key = KeyPair::generate().unwrap();
    let mut ca_params = CertificateParams::new(vec!["raft-ca".into()]).unwrap();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca = ca_params.self_signed(&ca_key).unwrap();
    let mut certs = Vec::new();
    let mut keys = Vec::new();
    for _ in 0..3 {
        let kp = KeyPair::generate().unwrap();
        let c = CertificateParams::new(vec!["localhost".into()])
            .unwrap()
            .signed_by(&kp, &ca, &ca_key)
            .unwrap();
        certs.push(c);
        keys.push(kp);
    }
    let roots = || {
        let mut r = rustls::RootCertStore::empty();
        r.add(ca.der().clone()).unwrap();
        r
    };
    let reservations: Vec<_> = (0..3)
        .map(|_| Some(TcpListener::bind("127.0.0.1:0").unwrap()))
        .collect();
    let addrs: Vec<_> = reservations
        .iter()
        .map(|l| l.as_ref().unwrap().local_addr().unwrap())
        .collect();
    drop(reservations);

    let dirs: Vec<_> = (0..3).map(|_| TempDir::new().unwrap()).collect();
    let mut transports: Vec<Arc<NetworkTransport>> = Vec::new();
    let mut mr_engines: Vec<MultiRaftEngine> = Vec::new();
    for (i, dir) in dirs.iter().enumerate() {
        let peers = (0..3)
            .filter(|j| *j != i)
            .map(|j| Peer {
                id: j as u64 + 1,
                address: addrs[j],
                server_name: "localhost".to_owned(),
                certificate_pin: certificate_pin(certs[j].der()),
            })
            .collect();
        let id = TlsIdentity {
            certificates: vec![certs[i].der().clone()],
            key: PrivateKeyDer::from(PrivatePkcs8KeyDer::from(keys[i].serialize_der())),
            roots: roots(),
        };
        let net = Arc::new(
            NetworkTransport::bind(NetworkConfig::new(i as u64 + 1, addrs[i], peers), id).unwrap(),
        );
        let gt: Arc<dyn GroupTransport> = net.clone();
        let mr = MultiRaftEngine::new(i as u64 + 1, [91; 16], dir.path(), gt).with_timings(
            Duration::from_millis(25),
            8,
            Duration::from_millis(1200),
            16 * 1024 * 1024,
        );
        transports.push(net);
        mr_engines.push(mr);
    }

    let mut stores: HashMap<(usize, u64), Arc<StorageEngine>> = HashMap::new();
    for &gid in &[10u64, 20] {
        for (i, mr) in mr_engines.iter().enumerate() {
            let sub = dirs[i].path().join(format!("g-{gid}"));
            std::fs::create_dir_all(&sub).unwrap();
            let eng = Arc::new(StorageEngine::open(&engine_cfg(&sub)).unwrap());
            let grp = mr
                .create_group(gid, vec![1, 2, 3], Arc::clone(&eng), None)
                .unwrap();
            transports[i].attach_group(gid, grp.mailbox()).unwrap();
            stores.insert((i, gid), eng);
        }
        mr_engines[if gid == 10 { 0 } else { 1 }]
            .campaign(gid)
            .unwrap();
    }

    for &gid in &[10u64, 20] {
        let mut leader_idx = None;
        until("mtls multiraft election", || {
            for (i, mr) in mr_engines.iter().enumerate() {
                if mr.status(gid).is_some_and(|s| s.is_leader) && mr.read_barrier(gid).is_ok() {
                    leader_idx = Some(i);
                    return true;
                }
            }
            false
        });
        let l = leader_idx.unwrap();
        mr_engines[l]
            .commit(
                gid,
                &[BatchOperation::Put {
                    key: format!("mtls-{gid}").into_bytes(),
                    value: format!("ok-{gid}").into_bytes(),
                }],
                None,
            )
            .unwrap();
        until("mtls multiraft convergence", || {
            let e0 = stores.get(&(0, gid)).unwrap().as_ref();
            let e1 = stores.get(&(1, gid)).unwrap().as_ref();
            let e2 = stores.get(&(2, gid)).unwrap().as_ref();
            digests_match(&[e0, e1, e2])
        });
    }

    for mr in &mr_engines {
        mr.shutdown();
    }
    for net in &transports {
        net.shutdown();
    }
}
