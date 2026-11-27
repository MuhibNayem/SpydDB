//! Production Multi-Raft: several databases on the same servers, each its own
//! Raft group, multiplexed over one pinned mutual-TLS peer transport.

mod raft_cluster;

use raft_cluster::{GroupSpec, RaftTestCluster, request, sql, until};
use serde_json::json;

fn count(reply: &raft_cluster::Reply) -> u64 {
    assert_eq!(
        reply.status,
        200,
        "{}",
        String::from_utf8_lossy(&reply.body)
    );
    reply.json()["rows"][0][0].as_u64().unwrap()
}

#[test]
fn each_database_is_its_own_raft_group_with_its_own_leader_and_quorum() {
    let groups = [
        GroupSpec {
            database: "orders".to_owned(),
            group_id: 1,
            voters: vec![1, 2, 3],
        },
        GroupSpec {
            database: "audit".to_owned(),
            group_id: 2,
            voters: vec![1, 2],
        },
    ];
    let mut cluster = RaftTestCluster::start(3, &groups, |_| {});
    cluster.elect(0, 1);
    cluster.elect(1, 2);
    cluster.elect(2, 1);

    // Every node reports exactly the groups it votes in, with real status.
    let node1 = request(
        cluster.node(1).http,
        "GET",
        "/v1/cluster/raft/groups",
        None,
        None,
    )
    .json();
    assert_eq!(node1["replicated"], true);
    let ids: Vec<u64> = node1["groups"]
        .as_array()
        .unwrap()
        .iter()
        .map(|group| group["group_id"].as_u64().unwrap())
        .collect();
    assert_eq!(ids, vec![0, 1, 2]);
    let node3 = request(
        cluster.node(3).http,
        "GET",
        "/v1/cluster/raft/groups",
        None,
        None,
    )
    .json();
    let ids: Vec<u64> = node3["groups"]
        .as_array()
        .unwrap()
        .iter()
        .map(|group| group["group_id"].as_u64().unwrap())
        .collect();
    assert_eq!(ids, vec![0, 1], "node 3 is not a voter of `audit`");

    // Writes to each group go to that group's leader and commit by its quorum.
    let orders_leader = cluster.node(2).http;
    assert_eq!(
        sql(
            orders_leader,
            Some("orders"),
            "create collection o { id: u64 primary, v: i64 }"
        )
        .status,
        200
    );
    assert_eq!(
        sql(orders_leader, Some("orders"), "o | insert { id: 1, v: 10 }").status,
        200
    );
    let audit_leader = cluster.node(1).http;
    assert_eq!(
        sql(
            audit_leader,
            Some("audit"),
            "create collection a { id: u64 primary }"
        )
        .status,
        200
    );
    assert_eq!(
        sql(audit_leader, Some("audit"), "a | insert { id: 1 }").status,
        200
    );

    // A follower of a group refuses the group's writes rather than diverging.
    let refused = sql(
        cluster.node(3).http,
        Some("orders"),
        "o | insert { id: 2, v: 20 }",
    );
    assert_eq!(
        refused.status,
        503,
        "{}",
        String::from_utf8_lossy(&refused.body)
    );

    // Stopping the `orders` leader moves only `orders`: a new leader is elected
    // from the survivors and takes writes, with the row the old leader
    // committed.
    cluster.node_mut(2).stop();
    let new_orders_leader = cluster.await_leader(1);
    assert_ne!(new_orders_leader, 2);
    let leader = cluster.node(new_orders_leader).http;
    until("the new orders leader accepts writes", || {
        sql(leader, Some("orders"), "o | insert { id: 3, v: 30 }").status == 200
    });
    assert_eq!(count(&sql(leader, Some("orders"), "o | count")), 2);

    // `audit` has voters {1, 2}: with node 2 gone it has no quorum, so it
    // refuses writes instead of accepting ones a quorum never saw.
    let no_quorum = sql(cluster.node(1).http, Some("audit"), "a | insert { id: 2 }");
    assert_eq!(
        no_quorum.status,
        503,
        "{}",
        String::from_utf8_lossy(&no_quorum.body)
    );

    // The main database (group 0, voters {1, 2, 3}) still has a quorum.
    let main_leader = cluster.await_leader(0);
    let main = cluster.node(main_leader).http;
    until("the main database accepts writes", || {
        sql(main, None, "create collection m { id: u64 primary }").status == 200
    });
}

#[test]
fn membership_and_leadership_change_through_the_api() {
    let groups = [GroupSpec {
        database: "orders".to_owned(),
        group_id: 1,
        voters: vec![1, 2, 3],
    }];
    let cluster = RaftTestCluster::start(3, &groups, |_| {});
    cluster.elect(1, 1);
    let moved = request(
        cluster.node(1).http,
        "POST",
        "/v1/cluster/raft/groups",
        None,
        Some(&json!({ "action": "transfer_leadership", "group_id": 1, "node_id": 3 })),
    );
    assert_eq!(
        moved.status,
        200,
        "{}",
        String::from_utf8_lossy(&moved.body)
    );
    until("node 3 leads orders", || cluster.node(3).leads(1));

    let removed = request(
        cluster.node(3).http,
        "POST",
        "/v1/cluster/raft/groups",
        None,
        Some(&json!({ "action": "remove_voter", "group_id": 1, "node_id": 2 })),
    );
    assert_eq!(
        removed.status,
        200,
        "{}",
        String::from_utf8_lossy(&removed.body)
    );
    until("the removal commits", || {
        cluster
            .node(3)
            .cluster
            .reports()
            .iter()
            .any(|report| report.group_id == 1 && report.voters == vec![1, 3])
    });

    let unknown = request(
        cluster.node(1).http,
        "POST",
        "/v1/cluster/raft/groups",
        None,
        Some(&json!({ "action": "campaign", "group_id": 9 })),
    );
    assert!(
        unknown.status >= 400,
        "a group this server is not in is refused"
    );
}

#[test]
fn fresh_voters_share_one_image_and_any_seeding_happens_through_the_log() {
    // Every voter of a group must start from one image. An empty store is
    // reproducible, but any write is not (each version carries its commit
    // time), which is why a replicated server seeds its bootstrap role through
    // the leader after replication starts instead of before.
    let open = |directory: &std::path::Path| {
        let mut config = spyd_core::config::SpydConfig::default();
        config.storage.data_dir = directory.to_path_buf();
        spyd_query::Database::open(&config).unwrap()
    };
    let first = tempfile::TempDir::new().unwrap();
    let second = tempfile::TempDir::new().unwrap();
    let a = open(first.path());
    let b = open(second.path());
    assert_eq!(
        spyd_raft::state_digest(a.engine()).unwrap(),
        spyd_raft::state_digest(b.engine()).unwrap(),
        "two empty stores share one image"
    );
    let seed = "create role admin { grant all on database(*) grant all on system(*) }";
    a.execute(seed).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(2));
    b.execute(seed).unwrap();
    assert_ne!(
        spyd_raft::state_digest(a.engine()).unwrap(),
        spyd_raft::state_digest(b.engine()).unwrap(),
        "independent seeding diverges, so it must not happen before replication"
    );
}
