//! End-to-end integration tests for Phase 2: network WAL streaming replication
//! (no shared filesystem), active split-brain fencing (`503 primary_fenced`),
//! and lease-gated promotion (`409 split_brain_risk` while unexpired).

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::sync::Arc;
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
        max_connections: 32,
        ..NetworkConfig::default()
    };
    cfg
}

fn start_server(dir: &Path) -> ServerHandle {
    let db = Database::open(&engine(dir)).unwrap();
    db.execute("create role admin { grant all on database(*) grant all on system(*) }")
        .unwrap();
    let cfg = ServerConfig {
        http_bind: Some("127.0.0.1:0".to_owned()),
        tokens: vec![ClientIdentity {
            token: "admin-tok".to_owned(),
            user: "admin".to_owned(),
            roles: vec!["admin".to_owned()],
            tenant: None,
            attributes: Default::default(),
        }],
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

fn exec_sql(addr: SocketAddr, sql: &str) -> HttpResp {
    http_req(
        addr,
        "POST",
        "/v1/query",
        Some("admin-tok"),
        Some(&json!({ "sql": sql })),
    )
}

fn until(label: &str, mut cond: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if cond() {
            return;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    panic!("timed out waiting for: {label}");
}

#[test]
fn network_wal_streaming_replicates_writes_without_shared_filesystem() {
    let dir_p = TempDir::new().unwrap();
    let dir_s = TempDir::new().unwrap();
    let primary = start_server(dir_p.path());
    let standby = start_server(dir_s.path());
    let p_addr = primary.http_address().unwrap();
    let s_addr = standby.http_address().unwrap();

    assert_eq!(
        exec_sql(
            p_addr,
            "create collection orders { id: u64 primary, item: text, amount: i64 }"
        )
        .status,
        200
    );
    for sql in [
        "orders | insert { id: 1, item: \"widget\", amount: 10 }",
        "orders | insert { id: 2, item: \"gadget\", amount: 20 }",
        "orders | insert { id: 3, item: \"spool\", amount: 30 }",
        "orders | where id == 1 | set { amount: 15 }",
        "orders | where id == 2 | delete",
    ] {
        assert_eq!(exec_sql(p_addr, sql).status, 200, "failed sql: {sql}");
    }

    let follow = http_req(
        s_addr,
        "POST",
        "/v1/replication/follow",
        Some("admin-tok"),
        Some(&json!({
            "primary_url": format!("http://{p_addr}"),
            "auth_token": "admin-tok",
            "interval_ms": 25
        })),
    );
    assert_eq!(
        follow.status,
        200,
        "{}",
        String::from_utf8_lossy(&follow.body)
    );

    until(
        "standby replicates DDL + DML + update + delete over HTTP",
        || {
            let q = exec_sql(s_addr, "orders | sort id asc");
            if q.status != 200 {
                return false;
            }
            let rows = q.json()["rows"].as_array().cloned().unwrap_or_default();
            rows.len() == 2 && rows[0][2] == json!(15) && rows[1][0] == json!(3)
        },
    );

    // Live incremental streaming after initial catch-up.
    assert_eq!(
        exec_sql(
            p_addr,
            "orders | insert { id: 4, item: \"bolt\", amount: 44 }"
        )
        .status,
        200
    );
    until("standby catches up incremental insert", || {
        let q = exec_sql(s_addr, "orders | sort id asc");
        q.status == 200 && q.json()["rows"].as_array().is_some_and(|r| r.len() == 3)
    });

    let st = http_req(
        s_addr,
        "GET",
        "/v1/replication/status",
        Some("admin-tok"),
        None,
    );
    assert_eq!(st.status, 200);
    let st_json = st.json();
    assert_eq!(st_json["fencing"]["role"], "standby");
    assert!(st_json["follower"]["frames_applied"].as_u64().unwrap() > 0);
    assert_eq!(st_json["follower"]["lag_lsn"], 0);

    standby.shutdown();
    primary.shutdown();
}

#[test]
fn active_fenced_promotion_blocks_stale_primary_writes_with_503() {
    let dir_p = TempDir::new().unwrap();
    let dir_s = TempDir::new().unwrap();
    let primary = start_server(dir_p.path());
    let standby = start_server(dir_s.path());
    let p_addr = primary.http_address().unwrap();
    let s_addr = standby.http_address().unwrap();

    assert_eq!(
        exec_sql(
            p_addr,
            "create collection items { id: u64 primary, name: text }"
        )
        .status,
        200
    );
    assert_eq!(
        exec_sql(p_addr, "items | insert { id: 1, name: \"one\" }").status,
        200
    );
    assert_eq!(
        http_req(
            p_addr,
            "POST",
            "/v1/replication/lease/renew",
            Some("admin-tok"),
            Some(&json!({ "node_id": "primary-1", "lease_ttl_ms": 15_000 })),
        )
        .status,
        200
    );
    assert_eq!(
        http_req(
            s_addr,
            "POST",
            "/v1/replication/follow",
            Some("admin-tok"),
            Some(&json!({
                "primary_url": format!("http://{p_addr}"),
                "auth_token": "admin-tok",
                "interval_ms": 25
            })),
        )
        .status,
        200
    );
    until("standby synced before promote", || {
        let q = exec_sql(s_addr, "items | count");
        q.status == 200 && q.json()["rows"] == json!([[1]])
    });

    // Active promotion fences old primary and promotes standby.
    let prom = http_req(
        s_addr,
        "POST",
        "/v1/replication/promote",
        Some("admin-tok"),
        Some(&json!({ "node_id": "standby-promoted", "lease_ttl_ms": 15_000 })),
    );
    assert_eq!(prom.status, 200, "{}", String::from_utf8_lossy(&prom.body));
    let prom_j = prom.json();
    assert_eq!(prom_j["promoted"], true);
    assert_eq!(prom_j["state"]["role"], "primary");
    assert!(prom_j["state"]["fencing_epoch"].as_u64().unwrap() >= 2);

    // Old primary MUST reject subsequent SQL writes, cluster inserts, and lease renewals.
    let stale_write = exec_sql(p_addr, "items | insert { id: 99, name: \"split-brain\" }");
    assert_eq!(stale_write.status, 503);
    assert_eq!(stale_write.json()["error"]["code"], "primary_fenced");

    let stale_cluster = http_req(
        p_addr,
        "POST",
        "/v1/cluster/insert",
        Some("admin-tok"),
        Some(&json!({ "collection": "items", "rows": [{ "id": 100, "name": "stale" }] })),
    );
    assert_eq!(stale_cluster.status, 503);
    assert_eq!(stale_cluster.json()["error"]["code"], "primary_fenced");

    let stale_renew = http_req(
        p_addr,
        "POST",
        "/v1/replication/lease/renew",
        Some("admin-tok"),
        Some(&json!({ "node_id": "primary-1", "lease_ttl_ms": 5_000 })),
    );
    assert_eq!(stale_renew.status, 503);
    assert_eq!(stale_renew.json()["error"]["code"], "primary_fenced");

    // Promoted standby accepts writes and holds the dataset.
    assert_eq!(
        exec_sql(s_addr, "items | insert { id: 2, name: \"new-leader\" }").status,
        200
    );
    let rows = exec_sql(s_addr, "items | sort id asc").json()["rows"]
        .as_array()
        .unwrap()
        .clone();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][0], json!(1));
    assert_eq!(rows[1][0], json!(2));

    standby.shutdown();
    primary.shutdown();
}

#[test]
fn split_brain_promotion_refused_until_lease_expires() {
    let dir_p = TempDir::new().unwrap();
    let dir_s = TempDir::new().unwrap();
    let primary = start_server(dir_p.path());
    let standby = start_server(dir_s.path());
    let p_addr = primary.http_address().unwrap();
    let s_addr = standby.http_address().unwrap();

    assert_eq!(
        exec_sql(
            p_addr,
            "create collection items { id: u64 primary, name: text }"
        )
        .status,
        200
    );
    assert_eq!(
        http_req(
            p_addr,
            "POST",
            "/v1/replication/lease/renew",
            Some("admin-tok"),
            Some(&json!({ "node_id": "primary-1", "lease_ttl_ms": 700 })),
        )
        .status,
        200
    );
    assert_eq!(
        exec_sql(p_addr, "items | insert { id: 1, name: \"lease-held\" }").status,
        200
    );
    assert_eq!(
        http_req(
            s_addr,
            "POST",
            "/v1/replication/follow",
            Some("admin-tok"),
            Some(&json!({
                "primary_url": format!("http://{p_addr}"),
                "auth_token": "admin-tok",
                "interval_ms": 20
            })),
        )
        .status,
        200
    );

    until("standby observed active primary lease", || {
        let q = exec_sql(s_addr, "items | count");
        let st = http_req(
            s_addr,
            "GET",
            "/v1/replication/status",
            Some("admin-tok"),
            None,
        );
        q.status == 200
            && q.json()["rows"] == json!([[1]])
            && st.json()["observed_primary_lease_until_us"]
                .as_i64()
                .unwrap_or(0)
                > 0
    });

    // Partition / kill primary while lease is still active.
    primary.shutdown();

    let blocked = http_req(
        s_addr,
        "POST",
        "/v1/replication/promote",
        Some("admin-tok"),
        Some(&json!({ "node_id": "standby-failover", "lease_ttl_ms": 5_000 })),
    );
    assert_eq!(
        blocked.status,
        409,
        "{}",
        String::from_utf8_lossy(&blocked.body)
    );
    assert_eq!(blocked.json()["error"]["code"], "split_brain_risk");

    // Wait past primary lease TTL, then promotion succeeds safely.
    std::thread::sleep(Duration::from_millis(850));
    let ok = http_req(
        s_addr,
        "POST",
        "/v1/replication/promote",
        Some("admin-tok"),
        Some(&json!({ "node_id": "standby-failover", "lease_ttl_ms": 5_000 })),
    );
    assert_eq!(ok.status, 200, "{}", String::from_utf8_lossy(&ok.body));
    assert_eq!(ok.json()["promoted"], true);
    assert_eq!(ok.json()["state"]["role"], "primary");
    assert_eq!(
        exec_sql(s_addr, "items | insert { id: 2, name: \"after-lease\" }").status,
        200
    );

    standby.shutdown();
}
