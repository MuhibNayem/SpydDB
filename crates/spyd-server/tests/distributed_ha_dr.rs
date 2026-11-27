//! End-to-end integration tests for Phase 3 & Phase 4 distributed production HA:
//! - Quorum-replicated ShardCatalog & coordinator failover
//! - Fenced 3-phase online split & rebalance under concurrent writers + write concern
//! - Replicated 2PC multi-shard transactions & coordinator crash recovery
//! - Multi-seed link health failover across CCS query, search, and CCR
//! - CCR automatic DDL creation & schema evolution
//! - Bidirectional active-active CCR with HLC LWW conflict resolution & loop prevention
//! - Cross-site DR drill, active-fencing failover, and failback

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use serde_json::{Value as JsonValue, json};
use spyd_core::config::{NetworkConfig, SpydConfig};
use spyd_query::Database;
use spyd_server::{ClientIdentity, Server, ServerConfig, ServerHandle};
use tempfile::TempDir;

fn engine(dir: &Path) -> SpydConfig {
    let mut cfg = SpydConfig::default();
    cfg.storage.data_dir = dir.join("store");
    cfg.network = NetworkConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        max_connections: 64,
        ..NetworkConfig::default()
    };
    cfg
}

fn start_node(dir: &Path, admin_tok: &str) -> ServerHandle {
    let db = Database::open(&engine(dir)).unwrap();
    db.execute("create role admin { grant all on database(*) grant all on system(*) }")
        .unwrap();
    // One identity store for the whole cluster, as a deployment has (a shared
    // token list or identity provider): a user's token is valid on every node,
    // so a cross-node operation can carry the caller's own identity.
    let tokens: Vec<ClientIdentity> = ["tok-1", "tok-2", "tok-3", admin_tok]
        .iter()
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .map(|token| ClientIdentity {
            token: (*token).to_owned(),
            user: "admin".to_owned(),
            roles: vec!["admin".to_owned()],
            tenant: None,
            attributes: Default::default(),
        })
        .collect();
    let cfg = ServerConfig {
        http_bind: Some("127.0.0.1:0".to_owned()),
        tokens,
        distributed_tx_recovery_millis: 200,
        ..ServerConfig::default()
    };
    Server::start(Arc::new(db), engine(dir), cfg).unwrap()
}

struct HttpResp {
    status: u16,
    body: Vec<u8>,
}

impl HttpResp {
    fn json(&self) -> JsonValue {
        serde_json::from_slice(&self.body).unwrap_or_else(|e| {
            panic!(
                "response status={} is not JSON ({e}): {}",
                self.status,
                String::from_utf8_lossy(&self.body)
            )
        })
    }
}

fn http_req(
    addr: SocketAddr,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: Option<&JsonValue>,
) -> HttpResp {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(15)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(15)))
        .unwrap();

    let payload = body
        .map(|v| serde_json::to_vec(v).unwrap())
        .unwrap_or_default();
    let mut hdr = format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n");
    if let Some(tok) = token {
        hdr.push_str(&format!("Authorization: Bearer {tok}\r\n"));
    }
    if body.is_some() {
        hdr.push_str("Content-Type: application/json\r\n");
        hdr.push_str(&format!("Content-Length: {}\r\n", payload.len()));
    }
    hdr.push_str("\r\n");
    stream.write_all(hdr.as_bytes()).unwrap();
    if !payload.is_empty() {
        stream.write_all(&payload).unwrap();
    }
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap();
    let sep = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let head = String::from_utf8_lossy(&raw[..sep]);
    let status = head
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse::<u16>()
        .unwrap();
    HttpResp {
        status,
        body: raw[sep + 4..].to_vec(),
    }
}

fn sql(addr: SocketAddr, tok: &str, stmt: &str) -> HttpResp {
    http_req(
        addr,
        "POST",
        "/v1/query",
        Some(tok),
        Some(&json!({ "sql": stmt })),
    )
}

#[test]
fn fenced_online_split_and_rebalance_under_concurrent_writers() {
    let d1 = TempDir::new().unwrap();
    let d2 = TempDir::new().unwrap();
    let n1 = start_node(d1.path(), "tok-1");
    let n2 = start_node(d2.path(), "tok-2");
    let a1 = n1.http_address().unwrap();
    let a2 = n2.http_address().unwrap();

    for node in [
        json!({ "node_id": "node-1", "http_url": format!("http://{a1}"), "role": "hybrid", "auth_token": "tok-1", "is_local": true }),
        json!({ "node_id": "node-2", "http_url": format!("http://{a2}"), "role": "data", "auth_token": "tok-2" }),
    ] {
        assert_eq!(
            http_req(a1, "POST", "/v1/cluster/nodes", Some("tok-1"), Some(&node)).status,
            200
        );
    }

    let ddl = "create collection if not exists items { id: u64 primary, tenant_id: i64 not_null, v: text not_null }";
    for (addr, tok) in [(a1, "tok-1"), (a2, "tok-2")] {
        assert_eq!(sql(addr, tok, ddl).status, 200);
    }
    assert_eq!(
        http_req(
            a1,
            "POST",
            "/v1/cluster/shards",
            Some("tok-1"),
            Some(&json!({
                "collection": "items",
                "shard_key": "tenant_id",
                "strategy": "range",
                "shard_count": 1,
                "nodes": ["node-1"],
            })),
        )
        .status,
        200
    );

    assert_eq!(
        http_req(
            a1,
            "POST",
            "/v1/cluster/insert",
            Some("tok-1"),
            Some(&json!({
                "collection": "items",
                "rows": [
                    { "id": 1, "tenant_id": 10, "v": "seed-left" },
                    { "id": 2, "tenant_id": 200, "v": "seed-right" },
                ]
            })),
        )
        .status,
        200
    );

    // Concurrent writers inserting across split boundary while split_shard executes.
    let stop_flag = Arc::new(AtomicBool::new(false));
    let stop_w = Arc::clone(&stop_flag);
    let writer = std::thread::spawn(move || {
        let mut ok_ids = Vec::new();
        for seq in 10u64..45 {
            let tid = if seq % 2 == 0 {
                250 + (seq as i64)
            } else {
                20 + (seq as i64) % 50
            };
            let r = http_req(
                a1,
                "POST",
                "/v1/cluster/insert",
                Some("tok-1"),
                Some(&json!({
                    "collection": "items",
                    "rows": [{ "id": seq, "tenant_id": tid, "v": format!("live-{seq}") }]
                })),
            );
            assert_eq!(
                r.status,
                200,
                "concurrent insert failed: {}",
                String::from_utf8_lossy(&r.body)
            );
            ok_ids.push(seq);
            if stop_w.load(Ordering::Acquire) && seq >= 25 {
                break;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        ok_ids
    });

    std::thread::sleep(Duration::from_millis(8));
    let sp = http_req(
        a1,
        "POST",
        "/v1/cluster/shards/split",
        Some("tok-1"),
        Some(&json!({
            "collection": "items",
            "shard_id": 0,
            "split_point": 100,
            "target_node": "node-2"
        })),
    );
    assert_eq!(sp.status, 200, "{}", String::from_utf8_lossy(&sp.body));
    stop_flag.store(true, Ordering::Release);
    let written_ids = writer.join().unwrap();

    let expected_total = 2 + written_ids.len();
    let count_q = http_req(
        a1,
        "POST",
        "/v1/cluster/query",
        Some("tok-1"),
        Some(&json!({ "sql": "items | count" })),
    )
    .json();
    assert_eq!(
        count_q["rows"][0][0], expected_total,
        "zero writes lost during split"
    );

    // Verify all tenant_id >= 100 rows now live strictly on node-2 and zero remain on node-1.
    let left_wrong = sql(a1, "tok-1", "items | where tenant_id >= 100 | count").json();
    assert_eq!(left_wrong["rows"][0][0], 0);
    let right_ok = sql(a2, "tok-2", "items | where tenant_id >= 100 | count").json();
    assert!(right_ok["rows"][0][0].as_u64().unwrap() > 0);

    // Concurrent rebalance back to node-1 also preserves every row with zero duplicates on node-2.
    let rb = http_req(
        a1,
        "POST",
        "/v1/cluster/shards/rebalance",
        Some("tok-1"),
        Some(&json!({ "collection": "items", "shard_id": 1, "to_node": "node-1" })),
    );
    assert_eq!(rb.status, 200, "{}", String::from_utf8_lossy(&rb.body));
    assert_eq!(sql(a2, "tok-2", "items | count").json()["rows"][0][0], 0);
    assert_eq!(
        sql(a1, "tok-1", "items | count").json()["rows"][0][0],
        expected_total
    );

    // Separate replica copies are refused: a shard is replicated by its node's
    // Raft replica set, so copies that could drift apart never exist.
    let copies = http_req(
        a1,
        "POST",
        "/v1/cluster/shards",
        Some("tok-1"),
        Some(&json!({
            "collection": "rep_items",
            "shard_key": "id",
            "strategy": "hash",
            "shard_count": 1,
            "replication_factor": 2,
            "nodes": ["node-1", "node-2"],
            "ddl": "create collection if not exists rep_items { id: u64 primary, v: text not_null }"
        })),
    );
    assert_eq!(
        copies.status,
        400,
        "{}",
        String::from_utf8_lossy(&copies.body)
    );
    assert_eq!(
        copies.json()["error"]["code"],
        "replica_sets_replicate_shards"
    );
    // A write concern weaker than the Raft majority cannot be honoured.
    let weak = http_req(
        a1,
        "POST",
        "/v1/cluster/insert",
        Some("tok-1"),
        Some(
            &json!({ "collection": "items", "write_concern": "one", "rows": [{ "id": 9_999, "v": "x" }] }),
        ),
    );
    assert_eq!(weak.status, 400, "{}", String::from_utf8_lossy(&weak.body));

    n2.shutdown();
    n1.shutdown();
}

#[test]
fn ccs_and_ccr_multi_seed_failover() {
    let d1 = TempDir::new().unwrap();
    let d2 = TempDir::new().unwrap();
    let n1 = start_node(d1.path(), "tok-1");
    let n2 = start_node(d2.path(), "tok-2");
    let a1 = n1.http_address().unwrap();
    let a2 = n2.http_address().unwrap();

    assert_eq!(
        sql(
            a2,
            "tok-2",
            "create collection if not exists metrics_ft { id: u64 primary, title: text not_null, index ft on (title) using fulltext }"
        )
        .status,
        200
    );
    assert_eq!(
        sql(
            a2,
            "tok-2",
            "metrics_ft | insert { id: 1, title: \"failover cluster search engine\" }"
        )
        .status,
        200
    );

    // Register remote link whose first seed is unreachable and second seed is alive!
    let link_res = http_req(
        a1,
        "POST",
        "/v1/cluster/links",
        Some("tok-1"),
        Some(&json!({
            "name": "east_ha",
            "seed_urls": ["http://127.0.0.1:1", format!("http://{a2}")],
            "auth_token": "tok-2"
        })),
    );
    assert_eq!(link_res.status, 200);

    let ccs_q = http_req(
        a1,
        "POST",
        "/v1/cluster/query",
        Some("tok-1"),
        Some(&json!({ "sql": "east_ha:metrics_ft | pick id, title" })),
    );
    assert_eq!(
        ccs_q.status,
        200,
        "{}",
        String::from_utf8_lossy(&ccs_q.body)
    );
    assert_eq!(ccs_q.json()["rows"].as_array().unwrap().len(), 1);

    let ccs_s = http_req(
        a1,
        "POST",
        "/v1/search",
        Some("tok-1"),
        Some(&json!({ "query": "failover", "clusters": ["east_ha"] })),
    );
    assert_eq!(
        ccs_s.status,
        200,
        "{}",
        String::from_utf8_lossy(&ccs_s.body)
    );
    assert_eq!(ccs_s.json()["total"], 1);

    let ccr = http_req(
        a1,
        "POST",
        "/v1/cluster/ccr",
        Some("tok-1"),
        Some(&json!({
            "name": "east_sub",
            "link_name": "east_ha",
            "remote_collection": "metrics_ft",
            "local_collection": "metrics_mirror",
            "bootstrap_existing": true
        })),
    );
    assert_eq!(ccr.status, 200, "{}", String::from_utf8_lossy(&ccr.body));
    assert_eq!(ccr.json()["subscription"]["docs_replicated"], 1);

    // Seed health on /topology reflects dead first seed (healthy=false) and live second seed.
    let topo = http_req(a1, "GET", "/v1/cluster/topology", Some("tok-1"), None).json();
    let health = topo["links"][0]["seed_health"].as_array().unwrap();
    assert_eq!(health[0]["healthy"], false);
    assert!(health[0]["consecutive_failures"].as_u64().unwrap() >= 1);
    assert_eq!(health[1]["healthy"], true);

    n1.shutdown();
    n2.shutdown();
}

#[test]
fn ccr_automatic_ddl_schema_replication() {
    let d1 = TempDir::new().unwrap();
    let d2 = TempDir::new().unwrap();
    let n1 = start_node(d1.path(), "tok-1");
    let n2 = start_node(d2.path(), "tok-2");
    let a1 = n1.http_address().unwrap();
    let a2 = n2.http_address().unwrap();

    assert_eq!(
        sql(
            a2,
            "tok-2",
            "create collection events { id: u64 primary, kind: string(32) not_null, msg: text not_null }"
        )
        .status,
        200
    );
    assert_eq!(
        sql(
            a2,
            "tok-2",
            "events | insert { id: 1, kind: \"boot\", msg: \"auto-ddl\" }"
        )
        .status,
        200
    );

    assert_eq!(
        http_req(
            a1,
            "POST",
            "/v1/cluster/links",
            Some("tok-1"),
            Some(&json!({ "name": "src", "seed_urls": [format!("http://{a2}")], "auth_token": "tok-2" })),
        )
        .status,
        200
    );

    // `events_mirror` does NOT exist on n1 yet -> auto_create_schema creates it & bootstraps row 1.
    let ccr = http_req(
        a1,
        "POST",
        "/v1/cluster/ccr",
        Some("tok-1"),
        Some(&json!({
            "name": "auto_ddl_sub",
            "link_name": "src",
            "remote_collection": "events",
            "local_collection": "events_mirror",
            "bootstrap_existing": true,
            "auto_create_schema": true
        })),
    );
    assert_eq!(ccr.status, 200, "{}", String::from_utf8_lossy(&ccr.body));
    assert_eq!(
        sql(a1, "tok-1", "events_mirror | pick id, kind, msg").json()["rows"],
        json!([[1, "boot", "auto-ddl"]])
    );

    // Evolve upstream schema (`alter collection ... { add severity: string }`) + insert new row.
    assert_eq!(
        sql(
            a2,
            "tok-2",
            "alter collection events { add severity: string }"
        )
        .status,
        200
    );
    assert_eq!(
        sql(
            a2,
            "tok-2",
            "events | insert { id: 2, kind: \"alert\", msg: \"disk\", severity: \"high\" }"
        )
        .status,
        200
    );

    let sync = http_req(
        a1,
        "POST",
        "/v1/cluster/ccr/sync",
        Some("tok-1"),
        Some(&json!({ "name": "auto_ddl_sub" })),
    );
    assert_eq!(sync.status, 200, "{}", String::from_utf8_lossy(&sync.body));
    let rows = sql(
        a1,
        "tok-1",
        "events_mirror | where id == 2 | pick id, severity",
    )
    .json()["rows"]
        .clone();
    assert_eq!(rows, json!([[2, "high"]]));

    n1.shutdown();
    n2.shutdown();
}

#[test]
fn ccr_active_active_bidirectional_conflict_resolution_and_loop_prevention() {
    let d1 = TempDir::new().unwrap();
    let d2 = TempDir::new().unwrap();
    let site_a = start_node(d1.path(), "tok-a");
    let site_b = start_node(d2.path(), "tok-b");
    let aa = site_a.http_address().unwrap();
    let ab = site_b.http_address().unwrap();

    let ddl = "create collection profiles { id: u64 primary, name: text not_null }";
    assert_eq!(sql(aa, "tok-a", ddl).status, 200);
    assert_eq!(sql(ab, "tok-b", ddl).status, 200);

    assert_eq!(
        http_req(
            aa,
            "POST",
            "/v1/cluster/links",
            Some("tok-a"),
            Some(&json!({ "name": "site_b", "seed_urls": [format!("http://{ab}")], "auth_token": "tok-b" })),
        )
        .status,
        200
    );
    assert_eq!(
        http_req(
            ab,
            "POST",
            "/v1/cluster/links",
            Some("tok-b"),
            Some(&json!({ "name": "site_a", "seed_urls": [format!("http://{aa}")], "auth_token": "tok-a" })),
        )
        .status,
        200
    );

    // Establish bidirectional subscriptions BEFORE disconnected conflicting writes so both logs capture commit timestamps.
    assert_eq!(
        http_req(
            aa,
            "POST",
            "/v1/cluster/ccr",
            Some("tok-a"),
            Some(&json!({
                "name": "a_from_b",
                "link_name": "site_b",
                "remote_collection": "profiles",
                "local_collection": "profiles",
                "bootstrap_existing": false,
                "bidirectional": true,
                "conflict_policy": "lww",
                "origin_cluster_id": "site_b"
            })),
        )
        .status,
        200
    );
    assert_eq!(
        http_req(
            ab,
            "POST",
            "/v1/cluster/ccr",
            Some("tok-b"),
            Some(&json!({
                "name": "b_from_a",
                "link_name": "site_a",
                "remote_collection": "profiles",
                "local_collection": "profiles",
                "bootstrap_existing": false,
                "bidirectional": true,
                "conflict_policy": "lww",
                "origin_cluster_id": "site_a"
            })),
        )
        .status,
        200
    );

    // Concurrent conflicting writes to primary key id=1 (Site B writes later -> higher timestamp).
    assert_eq!(
        sql(aa, "tok-a", "profiles | insert { id: 1, name: \"from-A\" }").status,
        200
    );
    std::thread::sleep(Duration::from_millis(8));
    assert_eq!(
        sql(ab, "tok-b", "profiles | insert { id: 1, name: \"from-B\" }").status,
        200
    );

    // Sync both sides: LWW converges both clusters deterministically to "from-B".
    let sa = http_req(
        aa,
        "POST",
        "/v1/cluster/ccr/sync",
        Some("tok-a"),
        Some(&json!({})),
    )
    .json();
    let sb = http_req(
        ab,
        "POST",
        "/v1/cluster/ccr/sync",
        Some("tok-b"),
        Some(&json!({})),
    )
    .json();
    assert!(sa["synced"][0]["conflicts_resolved"].as_u64().unwrap() >= 1);
    assert!(sb["synced"][0]["conflicts_resolved"].as_u64().unwrap() >= 1);

    assert_eq!(
        sql(aa, "tok-a", "profiles | pick id, name").json()["rows"],
        json!([[1, "from-B"]])
    );
    assert_eq!(
        sql(ab, "tok-b", "profiles | pick id, name").json()["rows"],
        json!([[1, "from-B"]])
    );

    // Conflict audit log recorded the resolved conflict.
    let conflicts = http_req(aa, "GET", "/v1/cluster/ccr/conflicts", Some("tok-a"), None).json();
    assert!(!conflicts["conflicts"].as_array().unwrap().is_empty());

    // Subsequent sync cycles must NOT echo writes infinitely (loop prevention).
    for _ in 0..3 {
        let sa2 = http_req(
            aa,
            "POST",
            "/v1/cluster/ccr/sync",
            Some("tok-a"),
            Some(&json!({})),
        )
        .json();
        let sb2 = http_req(
            ab,
            "POST",
            "/v1/cluster/ccr/sync",
            Some("tok-b"),
            Some(&json!({})),
        )
        .json();
        assert_eq!(sa2["synced"][0]["applied"], 0);
        assert_eq!(sb2["synced"][0]["applied"], 0);
    }

    site_a.shutdown();
    site_b.shutdown();
}

#[test]
fn cross_site_dr_drill_failover_and_failback() {
    let d_pri = TempDir::new().unwrap();
    let d_dr = TempDir::new().unwrap();
    let primary = start_node(d_pri.path(), "tok-p");
    let dr_site = start_node(d_dr.path(), "tok-d");
    let ap = primary.http_address().unwrap();
    let ad = dr_site.http_address().unwrap();

    assert_eq!(
        sql(
            ap,
            "tok-p",
            "create collection orders { id: u64 primary, item: text not_null }"
        )
        .status,
        200
    );
    assert_eq!(
        sql(ap, "tok-p", "orders | insert { id: 1, item: \"pre-dr\" }").status,
        200
    );
    assert_eq!(
        http_req(
            ap,
            "POST",
            "/v1/replication/lease/renew",
            Some("tok-p"),
            Some(&json!({ "node_id": "primary-dc", "lease_ttl_ms": 15_000 })),
        )
        .status,
        200
    );

    assert_eq!(
        http_req(
            ad,
            "POST",
            "/v1/replication/follow",
            Some("tok-d"),
            Some(&json!({ "primary_url": format!("http://{ap}"), "auth_token": "tok-p", "interval_ms": 20 })),
        )
        .status,
        200
    );

    // Wait for WAL catchup on DR site.
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        let st = http_req(ad, "GET", "/v1/replication/status", Some("tok-d"), None);
        let q = sql(ad, "tok-d", "orders | count");
        if q.status == 200
            && q.json()["rows"] == json!([[1]])
            && st.json()["follower"]["lag_lsn"] == 0
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(25));
    }

    assert_eq!(
        http_req(
            ad,
            "POST",
            "/v1/cluster/links",
            Some("tok-d"),
            Some(&json!({ "name": "primary_site", "seed_urls": [format!("http://{ap}")], "auth_token": "tok-p" })),
        )
        .status,
        200
    );

    // 1. Non-destructive DR drill verifies link reachability & zero lag.
    let drill = http_req(
        ad,
        "POST",
        "/v1/cluster/dr/drill",
        Some("tok-d"),
        Some(&json!({ "link_name": "primary_site" })),
    );
    assert_eq!(
        drill.status,
        200,
        "{}",
        String::from_utf8_lossy(&drill.body)
    );
    assert_eq!(drill.json()["ok"], true);
    assert_eq!(drill.json()["wal_lag_lsn"], 0);

    // 2. DR failover fences primary & promotes DR site cleanly.
    let failover = http_req(
        ad,
        "POST",
        "/v1/cluster/dr/failover",
        Some("tok-d"),
        Some(
            &json!({ "link_name": "primary_site", "node_id": "dr-promoted", "lease_ttl_ms": 15_000 }),
        ),
    );
    assert_eq!(
        failover.status,
        200,
        "{}",
        String::from_utf8_lossy(&failover.body)
    );
    let fo_j = failover.json();
    assert_eq!(fo_j["failed_over"], true);
    assert_eq!(fo_j["fenced_primary"], true);

    // Stale primary is actively fenced with 503 primary_fenced; DR site accepts writes.
    let stale_w = sql(ap, "tok-p", "orders | insert { id: 99, item: \"fenced\" }");
    assert_eq!(stale_w.status, 503);
    assert_eq!(stale_w.json()["error"]["code"], "primary_fenced");

    assert_eq!(
        sql(
            ad,
            "tok-d",
            "orders | insert { id: 2, item: \"during-failover\" }"
        )
        .status,
        200
    );

    // 3. Controlled failback orchestration succeeds cleanly.
    let failback = http_req(
        ad,
        "POST",
        "/v1/cluster/dr/failback",
        Some("tok-d"),
        Some(&json!({ "link_name": "primary_site" })),
    );
    assert_eq!(
        failback.status,
        200,
        "{}",
        String::from_utf8_lossy(&failback.body)
    );
    assert_eq!(failback.json()["failed_back"], true);

    primary.shutdown();
    dr_site.shutdown();
}
