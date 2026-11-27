//! Roles, row policies, masks, and access rules must be the same on every node
//! of a cluster, because a distributed query runs on each node under that
//! node's own security catalog. A change made on one node reaches every other
//! node before it is acknowledged, and a node whose security catalog is behind
//! refuses distributed work rather than answering under stale rules.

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

fn identity(token: &str, user: &str, role: &str) -> ClientIdentity {
    ClientIdentity {
        token: token.to_owned(),
        user: user.to_owned(),
        roles: vec![role.to_owned()],
        tenant: None,
        attributes: Default::default(),
    }
}

/// Every node shares one identity list, as a deployment does.
fn start_node(dir: &Path) -> ServerHandle {
    let db = Database::open(&engine(dir)).unwrap();
    db.execute("create role admin { grant all on database(*) grant all on system(*) }")
        .unwrap();
    let cfg = ServerConfig {
        http_bind: Some("127.0.0.1:0".to_owned()),
        tokens: vec![
            identity("admin-tok", "admin", "admin"),
            identity("reader-tok", "reader", "reader"),
        ],
        ..ServerConfig::default()
    };
    Server::start(Arc::new(db), engine(dir), cfg).unwrap()
}

struct Reply {
    status: u16,
    body: Vec<u8>,
}

impl Reply {
    fn json(&self) -> JsonValue {
        serde_json::from_slice(&self.body).unwrap_or_else(|e| {
            panic!(
                "{} is not JSON ({e}): {}",
                self.status,
                String::from_utf8_lossy(&self.body)
            )
        })
    }
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
}

fn call(
    addr: SocketAddr,
    method: &str,
    path: &str,
    token: &str,
    body: Option<&JsonValue>,
) -> Reply {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    let payload = body
        .map(|v| serde_json::to_vec(v).unwrap())
        .unwrap_or_default();
    let mut head = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nAuthorization: Bearer {token}\r\n"
    );
    if body.is_some() {
        head.push_str(&format!(
            "Content-Type: application/json\r\nContent-Length: {}\r\n",
            payload.len()
        ));
    }
    head.push_str("\r\n");
    stream.write_all(head.as_bytes()).unwrap();
    stream.write_all(&payload).unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap();
    let sep = raw.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
    let status = String::from_utf8_lossy(&raw[..sep])
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    Reply {
        status,
        body: raw[sep + 4..].to_vec(),
    }
}

fn sql(addr: SocketAddr, token: &str, statement: &str) -> Reply {
    call(
        addr,
        "POST",
        "/v1/query",
        token,
        Some(&json!({ "sql": statement })),
    )
}

/// Two nodes with `orders` sharded by tenant: tenants below 100 on node 1,
/// the rest on node 2.
fn cluster() -> (
    TempDir,
    TempDir,
    ServerHandle,
    ServerHandle,
    SocketAddr,
    SocketAddr,
) {
    let d1 = TempDir::new().unwrap();
    let d2 = TempDir::new().unwrap();
    let n1 = start_node(d1.path());
    let n2 = start_node(d2.path());
    let a1 = n1.http_address().unwrap();
    let a2 = n2.http_address().unwrap();
    for node in [
        json!({ "node_id": "node-1", "http_url": format!("http://{a1}"), "role": "hybrid", "auth_token": "admin-tok", "is_local": true }),
        json!({ "node_id": "node-2", "http_url": format!("http://{a2}"), "role": "data", "auth_token": "admin-tok" }),
    ] {
        let r = call(a1, "POST", "/v1/cluster/nodes", "admin-tok", Some(&node));
        assert_eq!(r.status, 200, "{}", r.text());
    }
    let r = call(
        a1,
        "POST",
        "/v1/cluster/shards",
        "admin-tok",
        Some(&json!({
            "collection": "orders",
            "shard_key": "tenant",
            "strategy": "range",
            "shard_count": 2,
            "split_points": [100],
            "nodes": ["node-1", "node-2"],
            "ddl": "create collection if not exists orders { id: u64 primary, tenant: i64 not_null, region: string(16) not_null, email: string(64) }"
        })),
    );
    assert_eq!(r.status, 200, "{}", r.text());
    let r = call(
        a1,
        "POST",
        "/v1/cluster/insert",
        "admin-tok",
        Some(&json!({
            "collection": "orders",
            "rows": [
                { "id": 1, "tenant": 10, "region": "us", "email": "a@x.test" },
                { "id": 2, "tenant": 20, "region": "eu", "email": "b@x.test" },
                { "id": 3, "tenant": 150, "region": "us", "email": "c@x.test" },
                { "id": 4, "tenant": 250, "region": "eu", "email": "d@x.test" }
            ]
        })),
    );
    assert_eq!(r.status, 200, "{}", r.text());
    (d1, d2, n1, n2, a1, a2)
}

fn opt_in(addr: SocketAddr, node: &str, enabled: bool) {
    let r = call(
        addr,
        "PUT",
        "/v1/cluster/security/sync",
        "admin-tok",
        Some(&json!({ "node_id": node, "enabled": enabled })),
    );
    assert_eq!(r.status, 200, "{}", r.text());
}

fn reader_rows(addr: SocketAddr) -> Reply {
    call(
        addr,
        "POST",
        "/v1/cluster/query",
        "reader-tok",
        Some(&json!({ "sql": "orders | pick id, region, email | sort id asc" })),
    )
}

#[test]
fn without_shared_security_a_node_never_answers_under_different_rules() {
    let (_d1, _d2, _n1, _n2, a1, a2) = cluster();
    // The same role on both nodes, but the policy on node 1 only: before
    // this fix the reader saw node 2's rows unfiltered and unmasked.
    for a in [a1, a2] {
        let r = sql(
            a,
            "admin-tok",
            "create role reader { grant select on collection(orders) }",
        );
        assert_eq!(r.status, 200, "{}", r.text());
    }
    let r = sql(
        a1,
        "admin-tok",
        r#"policy only_us on orders { filter: row.region == "us" mask email: "***" }"#,
    );
    assert_eq!(r.status, 200, "{}", r.text());
    let r = reader_rows(a1);
    assert_eq!(r.status, 409, "{}", r.text());
    assert!(r.text().contains("security"), "{}", r.text());
    assert!(
        !r.text().contains("d@x.test") && !r.text().contains("c@x.test"),
        "{}",
        r.text()
    );
}

#[test]
fn a_policy_created_on_one_opted_in_node_governs_rows_on_every_opted_in_node() {
    let (_d1, _d2, _n1, _n2, a1, a2) = cluster();
    opt_in(a1, "node-1", true);
    opt_in(a1, "node-2", true);

    for statement in [
        "create role reader { grant select on collection(orders) }",
        r#"policy only_us on orders { filter: row.region == "us" mask email: "***" }"#,
    ] {
        let r = sql(a1, "admin-tok", statement);
        assert_eq!(r.status, 200, "{statement}: {}", r.text());
    }

    // Node 2 has them as soon as node 1 acknowledged: no waiting, no polling.
    let catalog = call(a2, "GET", "/v1/catalog", "admin-tok", None).json();
    assert!(
        catalog["roles"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["name"] == "reader"),
        "{catalog}"
    );
    assert!(
        catalog["policies"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["name"] == "only_us"),
        "{catalog}"
    );
    let r = reader_rows(a1);
    assert_eq!(r.status, 200, "{}", r.text());
    assert_eq!(
        r.json()["rows"],
        json!([[1, "us", "***"], [3, "us", "***"]])
    );

    // A change on node 2 reaches node 1 the same way.
    let r = sql(a2, "admin-tok", "drop policy only_us");
    assert_eq!(r.status, 200, "{}", r.text());
    let r = reader_rows(a1);
    assert_eq!(r.status, 200, "{}", r.text());
    assert_eq!(r.json()["rows"].as_array().unwrap().len(), 4);

    // The sync view reports both nodes in and the push outcome.
    let view = call(a1, "GET", "/v1/cluster/security/sync", "admin-tok", None).json();
    assert_eq!(view["state"]["sync_enabled"], true, "{view}");
}

#[test]
fn an_opted_out_node_keeps_its_own_rules_and_is_refused_for_distributed_reads() {
    let (_d1, _d2, _n1, _n2, a1, a2) = cluster();
    opt_in(a1, "node-1", true);
    opt_in(a1, "node-2", true);
    let r = sql(
        a1,
        "admin-tok",
        "create role reader { grant select on collection(orders) }",
    );
    assert_eq!(r.status, 200, "{}", r.text());

    opt_in(a1, "node-2", false);
    let r = sql(
        a2,
        "admin-tok",
        r#"policy local_only on orders { filter: row.id == 4 }"#,
    );
    assert_eq!(r.status, 200, "{}", r.text());
    // Node 1 did not receive it: node 2 opted out.
    let catalog = call(a1, "GET", "/v1/catalog", "admin-tok", None).json();
    assert!(
        !catalog["policies"]
            .as_array()
            .unwrap()
            .iter()
            .any(|p| p["name"] == "local_only"),
        "{catalog}"
    );
    // And node 2 is not asked to answer under rules node 1 does not have.
    let r = reader_rows(a1);
    assert_eq!(r.status, 409, "{}", r.text());

    // Opting back in reconciles straight away (newest change wins).
    opt_in(a1, "node-2", true);
    let r = reader_rows(a1);
    assert_eq!(r.status, 200, "{}", r.text());
}

#[test]
fn sync_put_requires_json_and_coalesced_link_sync_reaches_linked_cluster() {
    let d1 = TempDir::new().unwrap();
    let d2 = TempDir::new().unwrap();
    let hub = start_node(d1.path());
    let spoke = start_node(d2.path());
    let hub_addr = hub.http_address().unwrap();
    let spoke_addr = spoke.http_address().unwrap();

    // PUT /v1/cluster/security/sync without Content-Type: application/json gets 415.
    let mut stream = TcpStream::connect(hub_addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let payload = br#"{"node_id":"node-1","enabled":true}"#;
    write!(
        stream,
        "PUT /v1/cluster/security/sync HTTP/1.1\r\nHost: {hub_addr}\r\nConnection: close\r\nAuthorization: Bearer admin-tok\r\nContent-Type: text/plain\r\nContent-Length: {}\r\n\r\n",
        payload.len()
    )
    .unwrap();
    stream.write_all(payload).unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap();
    let head = String::from_utf8_lossy(&raw);
    assert!(head.starts_with("HTTP/1.1 415 "), "{head}");

    // Opt spoke in so it accepts security snapshots from linked clusters.
    let spoke_state = call(spoke_addr, "GET", "/v1/cluster/security/state", "admin-tok", None).json();
    let spoke_node_id = spoke_state["local_node_id"].as_str().unwrap().to_owned();
    opt_in(spoke_addr, &spoke_node_id, true);

    // Link hub -> spoke with auth_token and enable sync_security via PUT.
    let created = call(
        hub_addr,
        "POST",
        "/v1/cluster/links",
        "admin-tok",
        Some(&json!({
            "name": "spoke",
            "seed_urls": [format!("http://{spoke_addr}")],
            "auth_token": "admin-tok",
            "environment": "staging",
            "sync_security": false
        })),
    );
    assert_eq!(created.status, 200, "{}", created.text());

    // Create a role on hub BEFORE enabling sync_security on the link.
    let r = sql(
        hub_addr,
        "admin-tok",
        "create role analyst { grant select on database(*) }",
    );
    assert_eq!(r.status, 200, "{}", r.text());

    // Opting the link in reconciles that exact link immediately.
    let enabled = call(
        hub_addr,
        "PUT",
        "/v1/cluster/security/sync",
        "admin-tok",
        Some(&json!({ "link": "spoke", "enabled": true })),
    );
    assert_eq!(enabled.status, 200, "{}", enabled.text());
    let spoke_cat = call(spoke_addr, "GET", "/v1/catalog", "admin-tok", None).json();
    assert!(
        spoke_cat["roles"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["name"] == "analyst"),
        "expected immediate opt-in push to spoke: {spoke_cat}"
    );

    // Subsequent role changes are pushed by the single coalesced link worker.
    let r = sql(
        hub_addr,
        "admin-tok",
        "create role auditor { grant select on system(*) }",
    );
    assert_eq!(r.status, 200, "{}", r.text());
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        let spoke_cat = call(spoke_addr, "GET", "/v1/catalog", "admin-tok", None).json();
        if spoke_cat["roles"]
            .as_array()
            .unwrap()
            .iter()
            .any(|r| r["name"] == "auditor")
        {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "coalesced link worker did not push auditor role to spoke: {spoke_cat}"
        );
        std::thread::sleep(Duration::from_millis(100));
    }

    hub.shutdown();
    spoke.shutdown();
}
