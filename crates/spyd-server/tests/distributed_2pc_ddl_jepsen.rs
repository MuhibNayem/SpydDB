//! Multi-node HTTP 2PC Transactional DDL + Coordinator Failover Verification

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
    let pos = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("valid HTTP response");
    let head = String::from_utf8_lossy(&raw[..pos]);
    let status = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap();
    HttpResp {
        status,
        body: raw[pos + 4..].to_vec(),
    }
}

fn sql(addr: SocketAddr, token: &str, q: &str) -> HttpResp {
    http_req(
        addr,
        "POST",
        "/v1/query",
        Some(token),
        Some(&json!({ "sql": q })),
    )
}

#[test]
fn distributed_2pc_transactional_ddl_commit_abort_and_failover_recovery() {
    let d1 = TempDir::new().unwrap();
    let d2 = TempDir::new().unwrap();
    let d3 = TempDir::new().unwrap();

    let n1 = start_node(d1.path(), "tok-1");
    let n2 = start_node(d2.path(), "tok-2");
    let n3 = start_node(d3.path(), "tok-3");

    let a1 = n1.http_address().unwrap();
    let a2 = n2.http_address().unwrap();
    let a3 = n3.http_address().unwrap();

    let cluster_nodes = vec![
        json!({ "node_id": "node-1", "http_url": format!("http://{a1}"), "auth_token": "tok-1" }),
        json!({ "node_id": "node-2", "http_url": format!("http://{a2}"), "auth_token": "tok-2" }),
        json!({ "node_id": "node-3", "http_url": format!("http://{a3}"), "auth_token": "tok-3" }),
    ];
    for (addr, tok, self_id) in [
        (a1, "tok-1", "node-1"),
        (a2, "tok-2", "node-2"),
        (a3, "tok-3", "node-3"),
    ] {
        for n in &cluster_nodes {
            assert_eq!(
                http_req(addr, "POST", "/v1/cluster/nodes", Some(tok), Some(n)).status,
                200
            );
        }
        assert_eq!(
            http_req(
                addr,
                "POST",
                "/v1/cluster/nodes",
                Some(tok),
                Some(&json!({ "node_id": self_id, "http_url": format!("http://{addr}"), "auth_token": tok, "is_local": true }))
            )
            .status,
            200
        );
    }

    // 1. Atomic multi-node 2PC DDL + DML in one distributed transaction!
    let tx_ok = http_req(
        a1,
        "POST",
        "/v1/cluster/tx",
        Some("tok-1"),
        Some(&json!({
            "ddl": ["create collection if not exists invoices { id: u64 primary, amt: i64 not_null }"],
            "operations": [
                { "node_id": "node-2", "collection": "invoices", "rows": [{ "id": 1, "amt": 250 }] },
                { "node_id": "node-3", "collection": "invoices", "rows": [{ "id": 2, "amt": 350 }] }
            ]
        })),
    );
    assert_eq!(
        tx_ok.status,
        200,
        "{}",
        String::from_utf8_lossy(&tx_ok.body)
    );
    assert_eq!(tx_ok.json()["committed"], true);
    assert_eq!(
        sql(a2, "tok-2", "invoices | pick amt").json()["rows"][0][0],
        250
    );
    assert_eq!(
        sql(a3, "tok-3", "invoices | pick amt").json()["rows"][0][0],
        350
    );

    // 2. Clean 2PC abort when node-3 rejects invalid DDL statement -> node-2 must NOT create `ghost_tbl`.
    let tx_abort = http_req(
        a1,
        "POST",
        "/v1/cluster/tx",
        Some("tok-1"),
        Some(&json!({
            "operations": [
                { "node_id": "node-2", "ddl": ["create collection ghost_tbl { id: u64 primary }"] },
                { "node_id": "node-3", "ddl": ["create collection invalid syntax {{{" ] }
            ]
        })),
    );
    assert_eq!(
        tx_abort.status,
        409,
        "{}",
        String::from_utf8_lossy(&tx_abort.body)
    );
    assert_ne!(sql(a2, "tok-2", "ghost_tbl | count").status, 200);

    // 3. Coordinator crash AFTER persisting & replicating Committed decision BEFORE Phase 2 commit for DDL + DML!
    let crash_tx = http_req(
        a1,
        "POST",
        "/v1/cluster/tx",
        Some("tok-1"),
        Some(&json!({
            "simulate_crash_after_decision": true,
            "operations": [
                {
                    "node_id": "node-2",
                    "ddl": ["create collection contracts { id: u64 primary, tag: text not_null }"],
                    "collection": "contracts",
                    "rows": [{ "id": 10, "tag": "alpha" }]
                },
                {
                    "node_id": "node-3",
                    "ddl": ["create collection contracts { id: u64 primary, tag: text not_null }"],
                    "collection": "contracts",
                    "rows": [{ "id": 11, "tag": "beta" }]
                }
            ]
        })),
    );
    assert_eq!(crash_tx.status, 503);
    let tx_id = crash_tx.json()["tx_id"].as_u64().unwrap();
    // Must NOT exist before Phase 2 commit applies!
    assert_ne!(sql(a2, "tok-2", "contracts | count").status, 200);
    assert_ne!(sql(a3, "tok-3", "contracts | count").status, 200);

    // The coordinator's own recovery worker finishes the committed
    // transaction: no operator call, and the DDL and the rows land together.
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    while std::time::Instant::now() < deadline
        && (sql(a2, "tok-2", "contracts | count").status != 200
            || sql(a3, "tok-3", "contracts | count").status != 200)
    {
        std::thread::sleep(Duration::from_millis(50));
    }
    let _ = tx_id;
    assert_eq!(
        sql(a2, "tok-2", "contracts | pick tag").json()["rows"][0][0],
        "alpha"
    );
    assert_eq!(
        sql(a3, "tok-3", "contracts | pick tag").json()["rows"][0][0],
        "beta"
    );

    n1.shutdown();
    n2.shutdown();
    n3.shutdown();
}
