//! End-to-end integration tests for Phase 2: multi-node hash/range sharding,
//! predicate pruning, scatter/gather global sort/limit, distributed partial-aggregate
//! merging, distributed BM25 full-text search, live split/rebalance, CCS, and CCR.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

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
        max_connections: 32,
        ..NetworkConfig::default()
    };
    cfg
}

fn start_node(dir: &Path, admin_tok: &str, include_reader: bool) -> ServerHandle {
    let db = Database::open(&engine(dir)).unwrap();
    db.execute("create role admin { grant all on database(*) grant all on system(*) }")
        .unwrap();
    db.execute("create role reader { grant select on database(*) }")
        .unwrap();
    // One identity store for the whole cluster, as a deployment has (a shared
    // token list or identity provider): a user's token is valid on every node,
    // so a cross-node operation can carry the caller's own identity.
    let mut tokens: Vec<ClientIdentity> = ["tok-1", "tok-2", "tok-3", admin_tok]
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

    if include_reader {
        tokens.push(ClientIdentity {
            token: "reader-tok".to_owned(),
            user: "reader".to_owned(),
            roles: vec!["reader".to_owned()],
            tenant: None,
            attributes: Default::default(),
        });
    }
    let cfg = ServerConfig {
        http_bind: Some("127.0.0.1:0".to_owned()),
        tokens,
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
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(10)))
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

#[test]
fn multi_node_sharding_scatter_gather_split_rebalance_search_ccs_and_ccr() {
    let d1 = TempDir::new().unwrap();
    let d2 = TempDir::new().unwrap();
    let d3 = TempDir::new().unwrap();

    let n1 = start_node(d1.path(), "tok-1", true);
    let n2 = start_node(d2.path(), "tok-2", false);
    let n3 = start_node(d3.path(), "tok-3", false);

    let a1 = n1.http_address().unwrap();
    let a2 = n2.http_address().unwrap();
    let a3 = n3.http_address().unwrap();

    // 1. Authorization & token redaction checks
    assert_eq!(
        http_req(a1, "GET", "/v1/cluster/topology", Some("reader-tok"), None).status,
        403
    );

    for node_req in [
        json!({ "node_id": "node-1", "http_url": format!("http://{a1}"), "role": "hybrid", "auth_token": "tok-1", "is_local": true }),
        json!({ "node_id": "node-2", "http_url": format!("http://{a2}"), "role": "data", "auth_token": "tok-2" }),
    ] {
        let r = http_req(
            a1,
            "POST",
            "/v1/cluster/nodes",
            Some("tok-1"),
            Some(&node_req),
        );
        assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
    }

    let topo = http_req(a1, "GET", "/v1/cluster/topology", Some("tok-1"), None);
    assert_eq!(topo.status, 200);
    let topo_text = String::from_utf8_lossy(&topo.body);
    assert!(
        !topo_text.contains("tok-1") && !topo_text.contains("tok-2"),
        "tokens must be redacted"
    );

    // 2. Range-sharded collection across node-1 & node-2
    let orders_ddl = "create collection if not exists orders { id: u64 primary, tenant_id: i64 not_null, region: string(32) not_null, amount: f64 not_null }";
    let shard_res = http_req(
        a1,
        "POST",
        "/v1/cluster/shards",
        Some("tok-1"),
        Some(&json!({
            "collection": "orders",
            "shard_key": "tenant_id",
            "strategy": "range",
            "shard_count": 2,
            "split_points": [100],
            "nodes": ["node-1", "node-2"],
            "ddl": orders_ddl
        })),
    );
    assert_eq!(
        shard_res.status,
        200,
        "{}",
        String::from_utf8_lossy(&shard_res.body)
    );

    // Unequal counts & distinct values per shard: shard0 (<100) has 4 rows, shard1 (>=100) has 2 rows
    let ins_res = http_req(
        a1,
        "POST",
        "/v1/cluster/insert",
        Some("tok-1"),
        Some(&json!({
            "collection": "orders",
            "rows": [
                { "id": 1, "tenant_id": 10, "region": "us", "amount": 10.0 },
                { "id": 2, "tenant_id": 20, "region": "us", "amount": 20.0 },
                { "id": 3, "tenant_id": 30, "region": "eu", "amount": 30.0 },
                { "id": 4, "tenant_id": 40, "region": "eu", "amount": 100.0 },
                { "id": 5, "tenant_id": 150, "region": "us", "amount": 90.0 },
                { "id": 6, "tenant_id": 250, "region": "eu", "amount": 20.0 }
            ]
        })),
    );
    assert_eq!(
        ins_res.status,
        200,
        "{}",
        String::from_utf8_lossy(&ins_res.body)
    );
    let ins_j = ins_res.json();
    assert_eq!(ins_j["inserted"], 6);
    assert_eq!(ins_j["routed_shards"]["0"], 4);
    assert_eq!(ins_j["routed_shards"]["1"], 2);

    // Verify physical isolation per node
    let c1 = http_req(
        a1,
        "POST",
        "/v1/query",
        Some("tok-1"),
        Some(&json!({ "sql": "orders | count" })),
    )
    .json();
    let c2 = http_req(
        a2,
        "POST",
        "/v1/query",
        Some("tok-2"),
        Some(&json!({ "sql": "orders | count" })),
    )
    .json();
    assert_eq!(c1["rows"][0][0], 4);
    assert_eq!(c2["rows"][0][0], 2);

    // 3. Predicate pruning to single shard
    let pruned_q = http_req(
        a1,
        "POST",
        "/v1/cluster/query",
        Some("tok-1"),
        Some(&json!({ "sql": "orders | where tenant_id == 150 | pick id, tenant_id, amount" })),
    );
    assert_eq!(pruned_q.status, 200);
    let pq_j = pruned_q.json();
    assert_eq!(pq_j["shards_queried"], 1);
    assert_eq!(pq_j["pruned_shards"], json!([1]));
    assert_eq!(pq_j["rows"].as_array().unwrap().len(), 1);
    assert_eq!(pq_j["rows"][0][0], 5);

    // 4. Scatter/gather global sort + skip + take across all shards
    let top_q = http_req(
        a1,
        "POST",
        "/v1/cluster/query",
        Some("tok-1"),
        Some(
            &json!({ "sql": "orders | pick id, amount | sort amount desc, id asc | skip 1 | take 3" }),
        ),
    );
    assert_eq!(
        top_q.status,
        200,
        "{}",
        String::from_utf8_lossy(&top_q.body)
    );
    let tq_j = top_q.json();
    assert_eq!(tq_j["shards_queried"], 2);
    // Ordered all: (4, 100), (5, 90), (3, 30), (2, 20), (6, 20), (1, 10) -> skip 1 take 3 = 5, 3, 2
    assert_eq!(tq_j["rows"], json!([[5, 90.0], [3, 30.0], [2, 20.0]]));

    // 5. Distributed GROUP BY + partial-aggregate merge (including weighted AVG)
    let agg_q = http_req(
        a1,
        "POST",
        "/v1/cluster/query",
        Some("tok-1"),
        Some(&json!({
            "sql": "orders | group by region | agg count() as cnt, sum(amount) as total, min(amount) as min_a, max(amount) as max_a, avg(amount) as avg_a | sort region asc"
        })),
    );
    assert_eq!(
        agg_q.status,
        200,
        "{}",
        String::from_utf8_lossy(&agg_q.body)
    );
    let aq_j = agg_q.json();
    let agg_rows = aq_j["rows"].as_array().unwrap();
    assert_eq!(agg_rows.len(), 2);
    // eu: (30, 100, 20) -> cnt=3, sum=150, min=20, max=100, avg=50
    assert_eq!(agg_rows[0][0], "eu");
    assert_eq!(agg_rows[0][1], 3);
    assert!((agg_rows[0][2].as_f64().unwrap() - 150.0).abs() < 1e-6);
    assert!((agg_rows[0][3].as_f64().unwrap() - 20.0).abs() < 1e-6);
    assert!((agg_rows[0][4].as_f64().unwrap() - 100.0).abs() < 1e-6);
    assert!((agg_rows[0][5].as_f64().unwrap() - 50.0).abs() < 1e-6);
    // us: (10, 20, 90) -> cnt=3, sum=120, min=10, max=90, avg=40
    assert_eq!(agg_rows[1][0], "us");
    assert_eq!(agg_rows[1][1], 3);
    assert!((agg_rows[1][5].as_f64().unwrap() - 40.0).abs() < 1e-6);

    // 6. Live split shard 0 at 35 -> moves tenant 40 (id=4) onto node-2
    let split_r = http_req(
        a1,
        "POST",
        "/v1/cluster/shards/split",
        Some("tok-1"),
        Some(&json!({
            "collection": "orders",
            "shard_id": 0,
            "split_point": 35,
            "target_node": "node-2"
        })),
    );
    assert_eq!(
        split_r.status,
        200,
        "{}",
        String::from_utf8_lossy(&split_r.body)
    );
    assert_eq!(split_r.json()["rows_migrated"], 1);
    let c1_after_split = http_req(
        a1,
        "POST",
        "/v1/query",
        Some("tok-1"),
        Some(&json!({ "sql": "orders | count" })),
    )
    .json();
    let c2_after_split = http_req(
        a2,
        "POST",
        "/v1/query",
        Some("tok-2"),
        Some(&json!({ "sql": "orders | count" })),
    )
    .json();
    assert_eq!(c1_after_split["rows"][0][0], 3);
    assert_eq!(c2_after_split["rows"][0][0], 3);
    let q_moved = http_req(
        a1,
        "POST",
        "/v1/cluster/query",
        Some("tok-1"),
        Some(&json!({ "sql": "orders | where tenant_id == 40 | pick id" })),
    )
    .json();
    assert_eq!(q_moved["shards_queried"], 1);
    assert_eq!(q_moved["rows"], json!([[4]]));

    // 7. Live rebalance new shard 2 back to node-1
    let rb_r = http_req(
        a1,
        "POST",
        "/v1/cluster/shards/rebalance",
        Some("tok-1"),
        Some(&json!({
            "collection": "orders",
            "shard_id": 2,
            "to_node": "node-1"
        })),
    );
    assert_eq!(rb_r.status, 200, "{}", String::from_utf8_lossy(&rb_r.body));
    assert_eq!(rb_r.json()["rows_migrated"], 1);
    let total_after_rb = http_req(
        a1,
        "POST",
        "/v1/cluster/query",
        Some("tok-1"),
        Some(&json!({ "sql": "orders | count" })),
    )
    .json();
    assert_eq!(total_after_rb["rows"][0][0], 6);

    // 8. Hash sharding + distributed BM25 /v1/search across nodes
    let art_ddl = "create collection if not exists articles { id: u64 primary, tenant_id: i64 not_null, title: text not_null, index ft_art on (title) using fulltext }";
    assert_eq!(
        http_req(
            a1,
            "POST",
            "/v1/cluster/shards",
            Some("tok-1"),
            Some(&json!({
                "collection": "articles",
                "shard_key": "tenant_id",
                "strategy": "hash",
                "shard_count": 4,
                "nodes": ["node-1", "node-2"],
                "ddl": art_ddl
            })),
        )
        .status,
        200
    );
    let arts: Vec<JsonValue> = (1..=8u64)
        .map(|i| json!({ "id": i, "tenant_id": (i as i64) * 17, "title": format!("distributed search engine benchmark doc {i}") }))
        .collect();
    assert_eq!(
        http_req(
            a1,
            "POST",
            "/v1/cluster/insert",
            Some("tok-1"),
            Some(&json!({ "collection": "articles", "rows": arts })),
        )
        .status,
        200
    );
    let dsearch = http_req(
        a1,
        "POST",
        "/v1/search",
        Some("tok-1"),
        Some(&json!({
            "query": "distributed",
            "collections": ["articles"],
            "distributed": true,
            "take": 20
        })),
    );
    assert_eq!(
        dsearch.status,
        200,
        "{}",
        String::from_utf8_lossy(&dsearch.body)
    );
    let ds_j = dsearch.json();
    assert_eq!(
        ds_j["total"], 8,
        "all 8 hits across both nodes must merge cleanly"
    );

    // 9. Cross-Cluster Search (CCS) + Cross-Cluster Replication (CCR) against node-3 (`edge_east`)
    assert_eq!(
        http_req(
            a3,
            "POST",
            "/v1/query",
            Some("tok-3"),
            Some(&json!({
                "sql": "create collection if not exists events { id: u64 primary, kind: string(32) not_null, msg: text not_null }"
            })),
        )
        .status,
        200
    );
    assert_eq!(
        http_req(
            a3,
            "POST",
            "/v1/query",
            Some("tok-3"),
            Some(&json!({
                "sql": "events | insert { id: 1, kind: \"boot\", msg: \"initial-remote\" }"
            })),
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
            Some(&json!({
                "name": "edge_east",
                "seed_urls": [format!("http://{a3}")],
                "auth_token": "tok-3"
            })),
        )
        .status,
        200
    );

    // CCS inline cluster prefix query
    let ccs_q = http_req(
        a1,
        "POST",
        "/v1/cluster/query",
        Some("tok-1"),
        Some(&json!({ "sql": "edge_east:events | pick id, kind, msg | sort id asc" })),
    );
    assert_eq!(
        ccs_q.status,
        200,
        "{}",
        String::from_utf8_lossy(&ccs_q.body)
    );
    let ccs_j = ccs_q.json();
    assert_eq!(ccs_j["clusters_queried"], json!(["edge_east"]));
    assert_eq!(ccs_j["rows"], json!([[1, "boot", "initial-remote"]]));

    // CCR bootstrap + incremental insert/update/delete sync
    assert_eq!(
        http_req(
            a1,
            "POST",
            "/v1/query",
            Some("tok-1"),
            Some(&json!({
                "sql": "create collection if not exists events_mirror { id: u64 primary, kind: string(32) not_null, msg: text not_null }"
            })),
        )
        .status,
        200
    );
    let ccr_create = http_req(
        a1,
        "POST",
        "/v1/cluster/ccr",
        Some("tok-1"),
        Some(&json!({
            "name": "events_sub",
            "link_name": "edge_east",
            "remote_collection": "events",
            "local_collection": "events_mirror",
            "bootstrap_existing": true
        })),
    );
    assert_eq!(
        ccr_create.status,
        200,
        "{}",
        String::from_utf8_lossy(&ccr_create.body)
    );
    assert_eq!(ccr_create.json()["subscription"]["docs_replicated"], 1);

    // Mutate remote events on node-3: insert 2 & 3, update 1, delete 3
    for sql in [
        "events | insert { id: 2, kind: \"tx\", msg: \"second\" }",
        "events | insert { id: 3, kind: \"tmp\", msg: \"to-delete\" }",
        "events | where id == 1 | set { msg: \"updated-v2\" }",
        "events | where id == 3 | delete",
    ] {
        assert_eq!(
            http_req(
                a3,
                "POST",
                "/v1/query",
                Some("tok-3"),
                Some(&json!({ "sql": sql }))
            )
            .status,
            200
        );
    }

    let sync_r = http_req(
        a1,
        "POST",
        "/v1/cluster/ccr/sync",
        Some("tok-1"),
        Some(&json!({ "name": "events_sub" })),
    );
    assert_eq!(
        sync_r.status,
        200,
        "{}",
        String::from_utf8_lossy(&sync_r.body)
    );
    let sync_j = sync_r.json();
    assert!(sync_j["synced"][0]["cursor"].as_u64().unwrap() > 0);
    assert_eq!(sync_j["synced"][0]["applied"], 4);

    let mirror_rows = http_req(
        a1,
        "POST",
        "/v1/query",
        Some("tok-1"),
        Some(&json!({ "sql": "events_mirror | pick id, msg | sort id asc" })),
    )
    .json();
    assert_eq!(
        mirror_rows["rows"],
        json!([[1, "updated-v2"], [2, "second"]])
    );
}
