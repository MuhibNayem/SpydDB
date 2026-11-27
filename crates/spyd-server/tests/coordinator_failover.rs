//! The cluster coordinator as a Raft replica set: its shard catalog and its
//! distributed-transaction log are committed by the coordinator group's
//! quorum, so losing the leader loses nothing, and the new leader's recovery
//! worker finishes what the old one started without an operator.

mod raft_cluster;

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use raft_cluster::{ADMIN, RaftTestCluster, request, sql, until};
use serde_json::{Value as JsonValue, json};
use spyd_core::config::{NetworkConfig, SpydConfig};
use spyd_query::Database;
use spyd_server::{ClientIdentity, Server, ServerConfig, ServerHandle};
use tempfile::TempDir;

fn tune(config: &mut ServerConfig) {
    config.distributed_tx_recovery_millis = 100;
    // Long enough that the lock check below runs inside the window on a
    // loaded machine: prepare, the logged crash and the reply all count.
    config.distributed_tx_timeout_millis = 6_000;
}

/// A standalone data node that accepts the cluster's admin identity.
fn participant(directory: &Path) -> ServerHandle {
    let mut engine = SpydConfig::default();
    engine.storage.data_dir = directory.join("store");
    engine.network = NetworkConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        max_connections: 64,
        ..NetworkConfig::default()
    };
    let database = Database::open(&engine).unwrap();
    database
        .execute("create role admin { grant all on database(*) grant all on system(*) }")
        .unwrap();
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
    Server::start(Arc::new(database), engine, config).unwrap()
}

fn url(address: SocketAddr) -> String {
    format!("http://{address}")
}

fn post(address: SocketAddr, path: &str, body: JsonValue) -> raft_cluster::Reply {
    request(address, "POST", path, None, Some(&body))
}

/// Register the coordinator replica set (on the leader) and the data nodes.
fn register(cluster: &RaftTestCluster, leader: u64, data: &[(&str, SocketAddr)]) {
    let members: Vec<String> = cluster.nodes.iter().map(|node| url(node.http)).collect();
    let coordinator = cluster.node(leader).http;
    let registered = post(
        coordinator,
        "/v1/cluster/nodes",
        json!({
            "node_id": "coord",
            "http_url": url(coordinator),
            "members": members,
            "role": "coordinator",
            "auth_token": ADMIN,
            "is_local": true
        }),
    );
    assert_eq!(
        registered.status,
        200,
        "{}",
        String::from_utf8_lossy(&registered.body)
    );
    for (id, address) in data {
        let registered = post(
            coordinator,
            "/v1/cluster/nodes",
            json!({ "node_id": id, "http_url": url(*address), "role": "data", "auth_token": ADMIN }),
        );
        assert_eq!(
            registered.status,
            200,
            "{}",
            String::from_utf8_lossy(&registered.body)
        );
    }
}

fn count(address: SocketAddr, statement: &str) -> Option<u64> {
    let reply = sql(address, None, statement);
    (reply.status == 200).then(|| reply.json()["rows"][0][0].as_u64().unwrap_or(0))
}

#[test]
fn the_catalog_survives_the_coordinator_leader_and_fails_closed_without_quorum() {
    let mut cluster = RaftTestCluster::start(3, &[], tune);
    cluster.elect(0, 1);
    let data_dir = TempDir::new().unwrap();
    let data = participant(data_dir.path());
    let data_address = data.http_address().unwrap();
    register(&cluster, 1, &[("data-1", data_address)]);

    let created = post(
        cluster.node(1).http,
        "/v1/cluster/shards",
        json!({
            "collection": "orders",
            "shard_key": "tenant_id",
            "strategy": "hash",
            "shard_count": 2,
            "nodes": ["coord", "data-1"],
            "ddl": "create collection if not exists orders { id: u64 primary, tenant_id: i64 not_null }"
        }),
    );
    assert_eq!(
        created.status,
        200,
        "{}",
        String::from_utf8_lossy(&created.body)
    );
    let generation = created.json()["generation"].as_u64().unwrap();
    // The data node received the published catalog.
    until("the data node has the catalog", || {
        request(data_address, "GET", "/v1/cluster/catalog/sync", None, None).json()["generation"]
            .as_u64()
            == Some(generation)
    });

    // The coordinator leader is lost. A survivor is elected and already holds
    // the catalog, because it was committed by the group's quorum.
    cluster.node_mut(1).stop();
    let leader = cluster.await_leader(0);
    let survivor = cluster.node(leader).http;
    until("the new leader serves the catalog", || {
        let reply = request(survivor, "GET", "/v1/cluster/catalog/sync", None, None);
        reply.status == 200 && reply.json()["generation"].as_u64() == Some(generation)
    });
    let sync = request(survivor, "GET", "/v1/cluster/catalog/sync", None, None).json();
    assert!(sync["collections"]["orders"].is_object(), "{sync}");

    // The new leader changes the catalog without any failover call.
    let more = post(
        survivor,
        "/v1/cluster/shards",
        json!({
            "collection": "users",
            "shard_key": "id",
            "strategy": "hash",
            "shard_count": 1,
            "nodes": ["data-1"],
            "ddl": "create collection if not exists users { id: u64 primary }"
        }),
    );
    assert_eq!(more.status, 200, "{}", String::from_utf8_lossy(&more.body));

    // With a second coordinator gone there is no quorum: a catalog change is
    // refused rather than written by a minority.
    let other = cluster
        .nodes
        .iter()
        .find(|node| node.id != leader && node.server.is_some())
        .map(|node| node.id)
        .unwrap();
    cluster.node_mut(other).stop();
    let refused = post(
        survivor,
        "/v1/cluster/shards",
        json!({
            "collection": "blocked",
            "shard_key": "id",
            "strategy": "hash",
            "shard_count": 1,
            "nodes": ["data-1"]
        }),
    );
    assert_eq!(
        refused.status,
        503,
        "{}",
        String::from_utf8_lossy(&refused.body)
    );
    data.shutdown();
}

fn ledger(cluster: &RaftTestCluster) -> (TempDir, TempDir, ServerHandle, ServerHandle) {
    let first_dir = TempDir::new().unwrap();
    let second_dir = TempDir::new().unwrap();
    let first = participant(first_dir.path());
    let second = participant(second_dir.path());
    register(
        cluster,
        1,
        &[
            ("p-1", first.http_address().unwrap()),
            ("p-2", second.http_address().unwrap()),
        ],
    );
    let created = post(
        cluster.node(1).http,
        "/v1/cluster/shards",
        json!({
            "collection": "ledger",
            "shard_key": "acct_id",
            "strategy": "range",
            "shard_count": 2,
            "split_points": [100],
            "nodes": ["p-1", "p-2"],
            "ddl": "create collection if not exists ledger { id: u64 primary, acct_id: i64 not_null, delta: i64 not_null }"
        }),
    );
    assert_eq!(
        created.status,
        200,
        "{}",
        String::from_utf8_lossy(&created.body)
    );
    (first_dir, second_dir, first, second)
}

#[test]
fn a_committed_transaction_is_finished_by_the_new_coordinator_leader() {
    let mut cluster = RaftTestCluster::start(3, &[], tune);
    cluster.elect(0, 1);
    let (_a, _b, first, second) = ledger(&cluster);
    let (p1, p2) = (
        first.http_address().unwrap(),
        second.http_address().unwrap(),
    );

    // The coordinator stops after its commit decision is durable in the
    // replicated log and before telling any participant.
    let crashed = post(
        cluster.node(1).http,
        "/v1/cluster/tx",
        json!({
            "simulate_crash_after_decision": true,
            "collection": "ledger",
            "rows": [
                { "id": 1, "acct_id": 5, "delta": -40 },
                { "id": 2, "acct_id": 500, "delta": 40 }
            ]
        }),
    );
    assert_eq!(
        crashed.status,
        503,
        "{}",
        String::from_utf8_lossy(&crashed.body)
    );
    assert_eq!(count(p1, "ledger | count"), Some(0));
    assert_eq!(count(p2, "ledger | count"), Some(0));
    cluster.node_mut(1).stop();

    // The survivors elect a leader whose recovery worker reads the decision
    // from the replicated log and applies it on both participants.
    cluster.await_leader(0);
    until(
        "both participants applied the committed transaction",
        || count(p1, "ledger | count") == Some(1) && count(p2, "ledger | count") == Some(1),
    );
    first.shutdown();
    second.shutdown();
}

#[test]
fn an_undecided_transaction_is_aborted_and_releases_its_locks() {
    let cluster = RaftTestCluster::start(3, &[], tune);
    cluster.elect(0, 1);
    let (_a, _b, first, second) = ledger(&cluster);
    let p1 = first.http_address().unwrap();

    // Every participant prepares (and locks its rows), then the coordinator
    // stops before deciding.
    let crashed = post(
        cluster.node(1).http,
        "/v1/cluster/tx",
        json!({
            "simulate_crash_before_decision": true,
            "collection": "ledger",
            "rows": [
                { "id": 7, "acct_id": 5, "delta": 1 },
                { "id": 8, "acct_id": 500, "delta": 1 }
            ]
        }),
    );
    assert_eq!(
        crashed.status,
        503,
        "{}",
        String::from_utf8_lossy(&crashed.body)
    );
    // While it is undecided, the prepared row is locked on the participant.
    let blocked = sql(p1, None, "ledger | insert { id: 7, acct_id: 5, delta: 99 }");
    assert_ne!(
        blocked.status,
        200,
        "{}",
        String::from_utf8_lossy(&blocked.body)
    );

    // After the timeout the coordinator aborts it through its write-once log
    // and the participant releases the lock; nothing of it was applied.
    until("the abandoned transaction is aborted", || {
        sql(p1, None, "ledger | insert { id: 7, acct_id: 5, delta: 99 }").status == 200
    });
    assert_eq!(count(p1, "ledger | where delta == 1 | count"), Some(0));
    std::thread::sleep(Duration::from_millis(50));
    first.shutdown();
    second.shutdown();
}
