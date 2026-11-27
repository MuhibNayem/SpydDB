//! Query-layer failover over real stores and a fault-injecting Raft transport.
use parking_lot::Mutex;
use spyd_core::config::SpydConfig;
use spyd_core::types::datum::Value;
use spyd_query::security::Session;
use spyd_query::{Database, RestorePoint};
use spyd_raft::{Envelope, Mailbox, Node, NodeConfig, Transport};
use std::collections::{HashMap, HashSet};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};
use tempfile::TempDir;

#[derive(Default)]
struct Network {
    endpoints: Mutex<HashMap<u64, Mailbox>>,
    blocked: Mutex<HashSet<(u64, u64)>>,
    block_append: AtomicBool,
}
impl Transport for Network {
    fn send(&self, envelope: Envelope) -> Result<(), String> {
        let m = &envelope.message;
        if self.block_append.load(Ordering::Acquire)
            && m.get_msg_type() == spyd_raft::MessageType::MsgAppend
        {
            return Err("append partition".to_owned());
        }
        if self.blocked.lock().contains(&(m.from, m.to)) {
            return Err("partition".to_owned());
        }
        let mailbox = self.endpoints.lock().get(&m.to).cloned().ok_or("offline")?;
        mailbox.step(envelope).map_err(|e| e.to_string())
    }
}
impl Network {
    fn isolate(&self, id: usize) {
        for peer in 0..3 {
            if peer != id {
                self.blocked.lock().insert((id as u64 + 1, peer as u64 + 1));
                self.blocked.lock().insert((peer as u64 + 1, id as u64 + 1));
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
fn until(label: &str, mut check: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if check() {
            return;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    panic!("timed out: {label}");
}
/// Each test runs a durable three-node cluster with short consensus timeouts
/// (700 ms per request, 160 ms elections). Several at once share one disk's
/// syncs and time out for that reason alone, so they run one at a time.
static SERIAL: Mutex<()> = Mutex::new(());

struct Cluster {
    network: Arc<Network>,
    nodes: Vec<Node>,
    databases: Vec<Database>,
    _dirs: Vec<TempDir>,
    settings: Vec<NodeConfig>,
    /// Held for the cluster's life; dropped last, after the nodes stop.
    _serial: parking_lot::MutexGuard<'static, ()>,
}
impl Cluster {
    fn new() -> Self {
        let serial = SERIAL.lock();
        let seed = TempDir::new().unwrap();
        let backup = TempDir::new().unwrap();
        let db = Database::open(&config(seed.path())).unwrap();
        let point = db.commit_sequence();
        db.backup_to(backup.path()).unwrap();
        drop(db);
        let dirs: Vec<_> = (0..3).map(|_| TempDir::new().unwrap()).collect();
        let mut databases: Vec<_> = dirs
            .iter()
            .map(|dir| {
                Database::restore_to(
                    backup.path(),
                    dir.path(),
                    RestorePoint::Sequence(point),
                    &config(dir.path()),
                )
                .unwrap()
            })
            .collect();
        let image = spyd_raft::state_digest(databases[0].engine()).unwrap();
        let network = Arc::new(Network::default());
        let mut nodes = Vec::new();
        let mut all_settings = Vec::new();
        for (index, db) in databases.iter_mut().enumerate() {
            assert_eq!(
                spyd_raft::state_digest(db.engine()).unwrap(),
                image,
                "bootstrap images differ"
            );
            let mut settings = NodeConfig::new(index as u64 + 1, [81; 16], vec![1, 2, 3]);
            settings.bootstrap_digest = Some(image);
            settings.tick = Duration::from_millis(20);
            settings.election_ticks = 8;
            settings.request_timeout = Duration::from_millis(700);
            all_settings.push(settings.clone());
            let node = db
                .configure_replication(|engine| Node::start(settings, engine, network.clone()))
                .unwrap();
            network
                .endpoints
                .lock()
                .insert(index as u64 + 1, node.mailbox());
            nodes.push(node);
        }
        nodes[0].campaign().unwrap();
        let cluster = Self {
            network,
            nodes,
            databases,
            _dirs: dirs,
            settings: all_settings,
            _serial: serial,
        };
        cluster.leader(None);
        cluster
    }
    fn restart(&mut self) {
        self.network.endpoints.lock().clear();
        self.nodes.clear();
        self.databases.clear();
        self.network.blocked.lock().clear();
        self.network.block_append.store(false, Ordering::Release);
        for (index, dir) in self._dirs.iter().enumerate() {
            let mut db = Database::open(&config(dir.path())).unwrap();
            assert!(
                db.execute("system | stats collections").is_err(),
                "detached cluster store served a query"
            );
            let node = db
                .configure_replication(|engine| {
                    Node::start(self.settings[index].clone(), engine, self.network.clone())
                })
                .unwrap();
            self.network
                .endpoints
                .lock()
                .insert(index as u64 + 1, node.mailbox());
            self.databases.push(db);
            self.nodes.push(node);
        }
        self.nodes[0].campaign().unwrap();
        self.leader(None);
    }
    fn leader(&self, exclude: Option<usize>) -> usize {
        let mut selected = None;
        until("query leader", || {
            for (index, node) in self.nodes.iter().enumerate() {
                if Some(index) == exclude {
                    continue;
                }
                assert!(node.status().failure.is_none(), "{:?}", node.status());
                if node.status().is_leader
                    && self.databases[index].synchronize_replication().is_ok()
                {
                    selected = Some(index);
                    return true;
                }
            }
            false
        });
        selected.unwrap()
    }
    fn failover(&self, old: usize) -> usize {
        self.network.isolate(old);
        self.leader(Some(old))
    }
}
impl Drop for Cluster {
    fn drop(&mut self) {
        self.network.endpoints.lock().clear();
        self.nodes.clear();
        self.databases.clear();
    }
}
fn run(db: &Database, query: &str) -> spyd_query::QueryResult {
    db.execute(query).unwrap_or_else(|e| panic!("{query}: {e}"))
}

#[test]
fn a_new_leader_refreshes_catalog_clock_rows_and_sql_metadata() {
    let cluster = Cluster::new();
    let old = cluster.leader(None);
    let db = &cluster.databases[old];
    run(
        db,
        "create collection events { id: u64 primary, value: i64 }",
    );
    run(db, "events | insert { id: 1, value: 10 }");
    let sequence = db.commit_sequence();
    let next = cluster.failover(old);
    let new = &cluster.databases[next];
    assert_eq!(
        run(new, "events | get id=1 | pick value").rows,
        vec![vec![Value::I64(10)]]
    );
    assert!(new.commit_sequence() >= sequence);
    run(new, "events | insert { id: 2, value: 20 }");
    assert!(new.commit_sequence() > sequence);
    assert_eq!(
        new.execute_sql("select value from events order by id")
            .unwrap()
            .rows,
        vec![vec![Value::I64(10)], vec![Value::I64(20)]]
    );
    assert!(db.execute("events | count").is_err());
    assert!(
        db.execute_sql("select * from pg_catalog.pg_tables")
            .is_err()
    );
    assert!(spyd_query::sql::translate(db, &Session::system(), "select 1").is_err());
    cluster.network.blocked.lock().clear();
    until("former leader follows", || {
        cluster.nodes[old].status().leader == next as u64 + 1
    });
    assert!(db.execute("events | count").is_err());
}

#[test]
fn transactions_and_prepared_plans_cannot_cross_a_leadership_epoch() {
    let cluster = Cluster::new();
    let old = cluster.leader(None);
    let db = &cluster.databases[old];
    run(
        db,
        "create collection events { id: u64 primary, value: i64 }",
    );
    run(db, "events | insert { id: 1, value: 10 }");
    let prepared = db
        .prepare_as(&Session::system(), "events | pick value")
        .unwrap();
    let mut tx = db.begin();
    tx.execute(&Session::system(), "events | get id=1 | set { value: 99 }")
        .unwrap();
    let next = cluster.failover(old);
    run(
        &cluster.databases[next],
        "events | get id=1 | set { value: 20 }",
    );
    assert!(
        db.execute_prepared_as(&Session::system(), &prepared, &[], &HashMap::new(), None)
            .is_err()
    );
    assert!(
        tx.execute(&Session::system(), "events | pick value")
            .is_err()
    );
    assert!(tx.commit().is_err());
    assert_eq!(
        run(&cluster.databases[next], "events | get id=1 | pick value").rows,
        vec![vec![Value::I64(20)]]
    );
}

#[test]
fn uncertain_writes_are_drained_before_reusing_the_logical_clock() {
    let cluster = Cluster::new();
    let leader = cluster.leader(None);
    let db = &cluster.databases[leader];
    run(
        db,
        "create collection uncertain { id: u64 primary, value: i64 }",
    );
    let before = db.commit_sequence();
    // Heartbeats/read-index responses still get through. Merely confirming a
    // quorum without draining the earlier append would reuse the old clock.
    cluster.network.block_append.store(true, Ordering::Release);
    let error = db
        .execute("uncertain | insert { id: 1, value: 10 }")
        .unwrap_err();
    assert!(matches!(
        error,
        spyd_core::SpydError::Replication {
            outcome_unknown: true,
            ..
        }
    ));
    assert!(
        db.execute("uncertain | count").is_err(),
        "read barrier overtook an unresolved proposal"
    );
    assert!(
        cluster.nodes[leader].status().is_leader,
        "heartbeat quorum should remain healthy"
    );
    cluster.network.block_append.store(false, Ordering::Release);
    until("uncertain commit settled", || {
        db.synchronize_replication().is_ok()
    });
    assert_eq!(
        run(db, "uncertain | get id=1 | pick value").rows,
        vec![vec![Value::I64(10)]]
    );
    let settled = db.commit_sequence();
    assert!(settled > before);
    run(db, "uncertain | insert { id: 2, value: 20 }");
    assert!(db.commit_sequence() > settled);
    assert_eq!(
        run(db, "uncertain | sort id | pick value").rows,
        vec![vec![Value::I64(10)], vec![Value::I64(20)]]
    );
}

#[test]
fn a_regained_leader_discards_old_plans_reservations_and_transaction_epochs() {
    let cluster = Cluster::new();
    let old = cluster.leader(None);
    let db = &cluster.databases[old];
    run(
        db,
        "create collection ids { id: u64 primary auto_increment, value: i64 }",
    );
    run(db, "ids | insert { value: 10 }");
    let prepared = db
        .prepare_as(&Session::system(), "ids | pick value")
        .unwrap();
    let mut tx = db.begin();
    tx.execute(&Session::system(), "ids | count").unwrap();
    let replacement = cluster.failover(old);
    run(
        &cluster.databases[replacement],
        "ids | insert { value: 20 }",
    );
    run(
        &cluster.databases[replacement],
        "create collection new_schema { id: u64 primary }",
    );
    cluster.network.blocked.lock().clear();
    until("old node caught up", || {
        cluster.nodes[old].status().leader == replacement as u64 + 1
    });
    // Fence the replacement and make the original node regain leadership.
    cluster.network.isolate(replacement);
    let current = cluster.leader(Some(replacement));
    if current != old {
        cluster.nodes[current]
            .transfer_leadership(old as u64 + 1)
            .unwrap();
    }
    until("original leader reelected", || {
        cluster.nodes[old].status().is_leader && db.synchronize_replication().is_ok()
    });
    assert!(
        db.execute_prepared_as(&Session::system(), &prepared, &[], &HashMap::new(), None)
            .is_err()
    );
    assert!(tx.execute(&Session::system(), "ids | count").is_err());
    tx.rollback();
    run(db, "ids | insert { value: 30 }");
    let rows = run(db, "ids | sort id | pick id, value").rows;
    assert_eq!(rows.len(), 3);
    assert!(rows.windows(2).all(|pair| pair[0][0] != pair[1][0]));
    assert_eq!(
        rows.iter().map(|row| row[1].clone()).collect::<Vec<_>>(),
        vec![Value::I64(10), Value::I64(20), Value::I64(30)]
    );
    assert!(db.catalog().collection_str("new_schema").is_some());
}

#[test]
fn cluster_transactions_keep_snapshots_and_stream_callbacks_can_query() {
    let cluster = Cluster::new();
    let leader = cluster.leader(None);
    let db = &cluster.databases[leader];
    run(
        db,
        "create collection snapshots { id: u64 primary, value: i64 }",
    );
    run(db, "snapshots | insert { id: 1, value: 10 }");
    let mut transaction = db.begin();
    assert_eq!(
        transaction
            .execute(&Session::system(), "snapshots | pick value")
            .unwrap()
            .rows,
        vec![vec![Value::I64(10)]]
    );
    run(db, "snapshots | get id=1 | set { value: 20 }");
    assert_eq!(
        transaction
            .execute(&Session::system(), "snapshots | pick value")
            .unwrap()
            .rows,
        vec![vec![Value::I64(10)]]
    );
    transaction.commit().unwrap();
    struct Sink<'a> {
        database: &'a Database,
        rows: Vec<Vec<Value>>,
    }
    impl spyd_query::QueryStreamSink for Sink<'_> {
        fn columns(&mut self, _: &[spyd_query::ResultColumn]) -> spyd_core::SpydResult<()> {
            Ok(())
        }
        fn row(&mut self, row: &[Value]) -> spyd_core::SpydResult<()> {
            assert_eq!(
                self.database.execute("snapshots | count")?.rows,
                vec![vec![Value::U64(1)]]
            );
            self.rows.push(row.to_vec());
            Ok(())
        }
    }
    let prepared = db
        .prepare_as(&Session::system(), "snapshots | pick value")
        .unwrap();
    let mut sink = Sink {
        database: db,
        rows: Vec::new(),
    };
    db.execute_prepared_query_stream_as(
        &Session::system(),
        &prepared,
        &[],
        &HashMap::new(),
        None,
        &mut sink,
    )
    .unwrap();
    assert_eq!(sink.rows, vec![vec![Value::I64(20)]]);
}

#[test]
fn database_restart_replays_metadata_and_invalidates_previous_instance_plans() {
    let mut cluster = Cluster::new();
    let leader = cluster.leader(None);
    run(
        &cluster.databases[leader],
        "create collection restart_rows { id: u64 primary, value: i64 }",
    );
    run(
        &cluster.databases[leader],
        "restart_rows | insert { id: 1, value: 10 }",
    );
    let prepared = cluster.databases[leader]
        .prepare_as(&Session::system(), "restart_rows | pick value")
        .unwrap();
    let before = cluster.databases[leader].commit_sequence();
    cluster.restart();
    let leader = cluster.leader(None);
    let db = &cluster.databases[leader];
    assert!(
        db.execute_prepared_as(&Session::system(), &prepared, &[], &HashMap::new(), None)
            .is_err()
    );
    assert_eq!(
        run(db, "restart_rows | pick value").rows,
        vec![vec![Value::I64(10)]]
    );
    run(db, "restart_rows | insert { id: 2, value: 20 }");
    assert!(db.commit_sequence() > before);
    assert_eq!(
        run(db, "restart_rows | count").rows,
        vec![vec![Value::U64(2)]]
    );
}

#[test]
fn cluster_maintenance_is_leader_fenced_and_preserves_query_state() {
    let cluster = Cluster::new();
    let leader = cluster.leader(None);
    let follower = (leader + 1) % 3;
    let db = &cluster.databases[leader];
    run(
        db,
        "create collection maintenance { id: u64 primary, value: i64 }",
    );
    run(db, "maintenance | insert { id: 1, value: 10 }");
    let policy = spyd_query::MigrationPolicy {
        event_time: None,
        target: spyd_query::StorageTier::Cold,
        older_than_micros: None,
        batch_rows: 16,
        keep_above_reads: None,
    };
    assert!(
        cluster.databases[follower]
            .migrate_storage(
                None,
                "maintenance",
                policy,
                &mut spyd_query::MigrationCursor::default()
            )
            .is_err()
    );
    assert!(cluster.databases[follower].collect_versions().is_err());
    assert!(
        cluster.databases[follower]
            .record_version_checkpoint()
            .is_err()
    );
    let result = db
        .migrate_storage(
            None,
            "maintenance",
            policy,
            &mut spyd_query::MigrationCursor::default(),
        )
        .unwrap();
    assert_eq!(result.moved, 1);
    run(db, "maintenance | get id=1 | set { value: 20 }");
    db.collect_versions().unwrap();
    assert_eq!(
        run(db, "maintenance | pick value").rows,
        vec![vec![Value::I64(20)]]
    );
    // The leader takes a consistent cluster backup (see
    // `the_leader_backs_up_a_raft_group_that_restores_standalone`), but a
    // member's WAL is not archived and key rotation needs coordination.
    let backup = TempDir::new().unwrap();
    db.backup_to(&backup.path().join("copy")).unwrap();
    assert!(backup.path().join("copy").join("backup.json").exists());
    assert!(db.archive_wal_to(&backup.path().join("wal")).is_err());
    assert!(db.rotate_keyring().is_err());
    assert!(db.retire_old_keys().is_err());
}

#[test]
fn role_permissions_row_policies_and_masks_survive_leader_refresh() {
    let cluster = Cluster::new();
    let old = cluster.leader(None);
    let db = &cluster.databases[old];
    run(
        db,
        "create collection secured { id: u64 primary, owner: text, secret: text }",
    );
    run(
        db,
        "create role secure_reader { grant select on collection(secured) }",
    );
    run(
        db,
        r#"secured | insert [
        { id: 1, owner: "reader", secret: "first-secret" },
        { id: 2, owner: "other", secret: "second-secret" }
    ]"#,
    );
    run(
        db,
        "policy owned_rows on secured { filter: session.user == row.owner }",
    );
    run(
        db,
        r#"policy hidden_secret on secured { mask secret: "masked" }"#,
    );
    let reader = Session::new("reader", ["secure_reader"]);
    let query = "secured | sort id | pick id, secret";
    let expected = vec![vec![Value::U64(1), Value::Text("masked".into())]];
    assert_eq!(db.execute_as(&reader, query).unwrap().rows, expected);
    let next = cluster.failover(old);
    let new = &cluster.databases[next];
    assert_eq!(new.execute_as(&reader, query).unwrap().rows, expected);
    assert!(
        new.execute_as(&Session::new("stranger", Vec::<String>::new()), query)
            .is_err()
    );
    assert!(db.execute_as(&reader, query).is_err());
}

#[test]
fn the_leader_backs_up_a_raft_group_that_restores_standalone() {
    let cluster = Cluster::new();
    let leader = cluster.leader(None);
    let db = &cluster.databases[leader];
    run(
        db,
        "create collection ledger { id: u64 primary, note: text, index by_note on note }",
    );
    // One consensus write for all rows, so the test does not load the disk
    // that the other clusters of this binary share.
    let rows = (0..300u64)
        .map(|id| format!("{{ id: {id}, note: \"n{id}\" }}"))
        .collect::<Vec<_>>()
        .join(", ");
    run(db, &format!("ledger | insert [{rows}]"));
    run(db, "ledger | where id < 100 | delete");
    run(db, "ledger | where id == 150 | set { note: \"changed\" }");
    let sequence = db.commit_sequence();

    // A follower cannot prove it holds every acknowledged write.
    let follower = (0..3).find(|index| *index != leader).unwrap();
    let refused = TempDir::new().unwrap();
    let error = cluster.databases[follower]
        .backup_to(&refused.path().join("copy"))
        .unwrap_err();
    assert!(error.to_string().contains("leader"), "{error}");

    let backup = TempDir::new().unwrap();
    let target = backup.path().join("copy");
    db.backup_to(&target).unwrap();
    let manifest: serde_json::Value =
        serde_json::from_slice(&std::fs::read(target.join("backup.json")).unwrap()).unwrap();
    assert!(manifest["consensus_index"].as_u64().unwrap() > 0);
    assert!(manifest["sequence"].as_u64().unwrap() >= sequence);

    let restore = TempDir::new().unwrap();
    let restored = Database::restore_to(
        &target,
        restore.path(),
        RestorePoint::Sequence(manifest["sequence"].as_u64().unwrap()),
        &config(restore.path()),
    )
    .unwrap();
    assert_eq!(
        run(&restored, "ledger | count").rows,
        vec![vec![Value::U64(200)]]
    );
    assert_eq!(
        run(&restored, "ledger | where note == \"changed\" | pick id").rows,
        vec![vec![Value::U64(150)]]
    );
    // The copy is standalone: it accepts writes without a consensus node.
    run(&restored, "ledger | insert { id: 1000, note: \"after\" }");
    assert_eq!(
        run(&restored, "ledger | count").rows,
        vec![vec![Value::U64(201)]]
    );
}
