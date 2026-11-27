//! One hub watches and browses linked clusters: live telemetry over one
//! stream per link, the Studio's fleet stream, and the `X-Spyd-Cluster`
//! proxy with its allowlist, loop guard, credential handling, and address
//! policy. Streams must not occupy HTTP worker slots.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{Value as JsonValue, json};
use spyd_core::config::{NetworkConfig, SpydConfig};
use spyd_query::Database;
use spyd_server::{ClientIdentity, FleetPublishConfig, Server, ServerConfig, ServerHandle};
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

fn start(dir: &Path, extra: Vec<ClientIdentity>, max_connections: usize) -> ServerHandle {
    start_with(dir, extra, max_connections, None)
}

fn start_with(
    dir: &Path,
    extra: Vec<ClientIdentity>,
    max_connections: usize,
    fleet_publish: Option<FleetPublishConfig>,
) -> ServerHandle {
    let mut config = engine(dir);
    config.network.max_connections = max_connections;
    let db = Database::open(&config).unwrap();
    db.execute("create role admin { grant all on database(*) grant all on system(*) }")
        .unwrap();
    db.execute("create role monitor { grant select on system(*) }")
        .unwrap();
    let mut tokens = vec![identity("admin-tok", "admin", "admin")];
    tokens.extend(extra);
    let cfg = ServerConfig {
        http_bind: Some("127.0.0.1:0".to_owned()),
        tokens,
        fleet_publish,
        ..ServerConfig::default()
    };
    Server::start(Arc::new(db), config, cfg).unwrap()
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
    headers: &[(&str, &str)],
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
    for (name, value) in headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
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

/// Open an event stream and return its reader once the headers are read.
fn open_stream(addr: SocketAddr, path: &str, token: &str) -> (u16, BufReader<TcpStream>) {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(20)))
        .unwrap();
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {token}\r\nAccept: text/event-stream\r\n\r\n"
    )
    .unwrap();
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    let status = line.split_whitespace().nth(1).unwrap().parse().unwrap();
    loop {
        line.clear();
        reader.read_line(&mut line).unwrap();
        if line == "\r\n" || line.is_empty() {
            break;
        }
    }
    (status, reader)
}

/// Read events until one named `name` whose data satisfies `accept`.
fn wait_event(
    reader: &mut BufReader<TcpStream>,
    name: &str,
    accept: impl Fn(&JsonValue) -> bool,
) -> JsonValue {
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut event = String::new();
    let mut line = String::new();
    while Instant::now() < deadline {
        line.clear();
        if reader.read_line(&mut line).unwrap_or(0) == 0 {
            panic!("the stream closed before `{name}`");
        }
        let trimmed = line.trim_end();
        if let Some(value) = trimmed.strip_prefix("event: ") {
            event = value.to_owned();
        } else if let Some(data) = trimmed.strip_prefix("data: ")
            && event == name
        {
            let parsed: JsonValue = serde_json::from_str(data).unwrap();
            if accept(&parsed) {
                return parsed;
            }
        }
    }
    panic!("no `{name}` event in time");
}

fn fleet_cluster(hub: SocketAddr, name: &str) -> Option<JsonValue> {
    let fleet = call(hub, "GET", "/v1/cluster/fleet", "admin-tok", &[], None).json();
    fleet["clusters"]
        .as_array()
        .unwrap()
        .iter()
        .find(|cluster| cluster["name"] == name)
        .cloned()
}

#[test]
fn a_hub_watches_and_browses_a_linked_cluster() {
    let spoke_dir = TempDir::new().unwrap();
    let hub_dir = TempDir::new().unwrap();
    let spoke = start(
        spoke_dir.path(),
        vec![
            identity("monitor-tok", "fleet", "monitor"),
            identity("reader-tok", "reader", "admin"),
        ],
        32,
    );
    // The hub accepts few connections, to show streams do not use them up.
    let hub = start(
        hub_dir.path(),
        vec![identity("hub-only-tok", "hubber", "admin")],
        6,
    );
    let spoke_addr = spoke.http_address().unwrap();
    let hub_addr = hub.http_address().unwrap();

    // Telemetry needs cluster admin or the monitor role.
    let (status, _) = open_stream(spoke_addr, "/v1/cluster/telemetry/stream", "nope");
    assert_eq!(status, 401);
    let one_shot = call(
        spoke_addr,
        "GET",
        "/v1/cluster/telemetry",
        "monitor-tok",
        &[],
        None,
    );
    assert_eq!(one_shot.status, 200, "{}", one_shot.text());
    assert!(
        one_shot.json()["topology"]["security"]["fingerprint"].is_string(),
        "{}",
        one_shot.text()
    );

    // A plaintext production link to a non-loopback host is refused.
    let refused = call(
        hub_addr,
        "POST",
        "/v1/cluster/links",
        "admin-tok",
        &[],
        Some(&json!({ "name": "far", "seed_urls": ["http://10.9.9.9:8080"] })),
    );
    assert_eq!(refused.status, 400, "{}", refused.text());

    let created = call(
        hub_addr,
        "POST",
        "/v1/cluster/links",
        "admin-tok",
        &[],
        Some(&json!({
            "name": "spoke",
            "seed_urls": [format!("http://{spoke_addr}")],
            "telemetry_token": "monitor-tok",
            "environment": "staging"
        })),
    );
    assert_eq!(created.status, 200, "{}", created.text());
    let topology = created.text();
    assert!(
        !topology.contains("monitor-tok"),
        "a token leaked: {topology}"
    );

    // The hub connects and keeps the spoke's latest summary.
    let deadline = Instant::now() + Duration::from_secs(20);
    let connected = loop {
        if let Some(cluster) = fleet_cluster(hub_addr, "spoke")
            && cluster["status"] == "connected"
            && cluster["summary"].is_object()
        {
            break cluster;
        }
        assert!(
            Instant::now() < deadline,
            "{:?}",
            fleet_cluster(hub_addr, "spoke")
        );
        std::thread::sleep(Duration::from_millis(100));
    };
    assert_eq!(connected["environment"], "staging");
    assert!(
        connected["summary"]["uptime_secs"].is_number(),
        "{connected}"
    );
    assert!(fleet_cluster(hub_addr, "local").is_some());

    // The Studio stream starts with a snapshot that includes the spoke.
    let (status, mut fleet) = open_stream(hub_addr, "/v1/cluster/fleet/stream", "admin-tok");
    assert_eq!(status, 200);
    wait_event(&mut fleet, "snapshot", |data| {
        data["clusters"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["name"] == "spoke")
    });

    // Many open streams, more than the hub's connection limit, and ordinary
    // requests still get through: streams are not on HTTP workers.
    let mut held = Vec::new();
    for _ in 0..10 {
        let (status, reader) = open_stream(hub_addr, "/v1/cluster/fleet/stream", "admin-tok");
        assert_eq!(status, 200);
        held.push(reader);
    }
    let started = Instant::now();
    let r = call(
        hub_addr,
        "POST",
        "/v1/query",
        "admin-tok",
        &[],
        Some(&json!({ "sql": "system | stats wal" })),
    );
    assert_eq!(r.status, 200, "{}", r.text());
    assert!(started.elapsed() < Duration::from_secs(2));
    drop(held);

    // Browsing the spoke through the hub.
    let r = call(
        spoke_addr,
        "POST",
        "/v1/query",
        "admin-tok",
        &[],
        Some(&json!({ "sql": "create collection only_on_spoke { id: u64 primary }" })),
    );
    assert_eq!(r.status, 200, "{}", r.text());
    let via = [("X-Spyd-Cluster", "spoke")];
    let r = call(hub_addr, "GET", "/v1/catalog", "admin-tok", &via, None);
    assert_eq!(r.status, 200, "{}", r.text());
    assert!(r.text().contains("only_on_spoke"), "{}", r.text());
    let local = call(hub_addr, "GET", "/v1/catalog", "admin-tok", &[], None);
    assert!(!local.text().contains("only_on_spoke"));

    // The allowlist, the loop guard, unknown clusters, and remote 401s.
    let r = call(
        hub_addr,
        "GET",
        "/v1/cluster/catalog/sync",
        "admin-tok",
        &via,
        None,
    );
    assert_eq!(r.status, 403, "{}", r.text());
    let r = call(
        hub_addr,
        "GET",
        "/v1/catalog",
        "admin-tok",
        &[("X-Spyd-Cluster", "spoke"), ("X-Spyd-Proxy-Hop", "1")],
        None,
    );
    assert_eq!(r.status, 400, "{}", r.text());
    let r = call(
        hub_addr,
        "GET",
        "/v1/catalog",
        "admin-tok",
        &[("X-Spyd-Cluster", "nowhere")],
        None,
    );
    assert_eq!(r.status, 404, "{}", r.text());
    let r = call(hub_addr, "GET", "/v1/catalog", "hub-only-tok", &via, None);
    assert_eq!(r.status, 502, "{}", r.text());
    assert_eq!(r.json()["error"]["code"], "remote_cluster_unauthorized");

    // A link pointed at a cloud metadata address is never connected to.
    let r = call(
        hub_addr,
        "POST",
        "/v1/cluster/links",
        "admin-tok",
        &[],
        Some(
            &json!({ "name": "imds", "seed_urls": ["http://169.254.169.254:80"], "environment": "development" }),
        ),
    );
    assert_eq!(r.status, 200, "{}", r.text());
    let r = call(
        hub_addr,
        "GET",
        "/v1/catalog",
        "admin-tok",
        &[("X-Spyd-Cluster", "imds")],
        None,
    );
    assert_eq!(r.status, 502, "{}", r.text());
    assert!(r.text().contains("not allowed"), "{}", r.text());

    // When the spoke goes away, the hub says so rather than showing stale data as live.
    spoke.shutdown();
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let status = fleet_cluster(hub_addr, "spoke").unwrap()["status"].clone();
        if status != "connected" {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the hub never noticed the spoke stopped"
        );
        std::thread::sleep(Duration::from_millis(200));
    }

    // Deleting the link removes the cluster from the fleet.
    let r = call(
        hub_addr,
        "DELETE",
        "/v1/cluster/links/spoke",
        "admin-tok",
        &[],
        None,
    );
    assert_eq!(r.status, 200, "{}", r.text());
    assert!(fleet_cluster(hub_addr, "spoke").is_none());
    hub.shutdown();
}

fn until(what: &str, mut ready: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while !ready() {
        assert!(Instant::now() < deadline, "timed out waiting until {what}");
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[test]
fn a_cluster_the_hub_cannot_reach_publishes_by_dialling_in() {
    let hub_dir = TempDir::new().unwrap();
    let spoke_dir = TempDir::new().unwrap();
    let hub = start(
        hub_dir.path(),
        vec![
            identity("edge-pub-tok", "edge-publisher", "monitor"),
            identity("other-tok", "someone-else", "monitor"),
        ],
        8,
    );
    let hub_addr = hub.http_address().unwrap();

    // A dial-in link has no seeds; it names the identity allowed to publish.
    let created = call(
        hub_addr,
        "POST",
        "/v1/cluster/links",
        "admin-tok",
        &[],
        Some(&json!({
            "name": "edge",
            "environment": "staging",
            "inbound_user": "edge-publisher"
        })),
    );
    assert_eq!(created.status, 200, "{}", created.text());
    until("the hub lists the dial-in link", || {
        fleet_cluster(hub_addr, "edge").is_some_and(|cluster| cluster["status"] == "waiting")
    });

    // Nobody else may publish under that name, and an unknown name gets the
    // same answer, so names cannot be probed.
    for (token, name) in [("other-tok", "edge"), ("edge-pub-tok", "nonexistent")] {
        let refused = call(
            hub_addr,
            "GET",
            "/v1/cluster/fleet/publish",
            token,
            &[("X-Spyd-Cluster-Name", name)],
            None,
        );
        assert_eq!(refused.status, 403, "{token} as {name}: {}", refused.text());
    }

    // The spoke dials the hub; the hub shows it live without ever
    // connecting to it.
    let spoke = start_with(
        spoke_dir.path(),
        Vec::new(),
        8,
        Some(FleetPublishConfig {
            hub_url: format!("http://{hub_addr}"),
            token: "edge-pub-tok".to_owned(),
            name: "edge".to_owned(),
            ca_cert_pem: None,
            certificate_pin: None,
        }),
    );
    until("the published cluster is connected with a summary", || {
        fleet_cluster(hub_addr, "edge").is_some_and(|cluster| {
            cluster["status"] == "connected" && cluster["summary"]["version"].is_string()
        })
    });
    let cluster = fleet_cluster(hub_addr, "edge").unwrap();
    assert_eq!(cluster["environment"], "staging", "{cluster}");

    // Publishers hold no HTTP workers: the hub still answers.
    for _ in 0..4 {
        assert_eq!(
            call(hub_addr, "GET", "/v1/cluster/fleet", "admin-tok", &[], None).status,
            200
        );
    }

    // When the spoke goes away the hub says so.
    drop(spoke);
    until("the hub notices the publisher left", || {
        fleet_cluster(hub_addr, "edge").is_some_and(|cluster| cluster["status"] == "reconnecting")
    });

    // Removing the link removes the cluster.
    let removed = call(
        hub_addr,
        "DELETE",
        "/v1/cluster/links/edge",
        "admin-tok",
        &[],
        None,
    );
    assert_eq!(removed.status, 200, "{}", removed.text());
    until("the cluster leaves the fleet", || {
        fleet_cluster(hub_addr, "edge").is_none()
    });
}

#[test]
fn link_and_proxy_hardening_rejects_reserved_names_encoded_traversal_and_duplicate_headers() {
    let spoke_dir = TempDir::new().unwrap();
    let hub_dir = TempDir::new().unwrap();
    let spoke = start(spoke_dir.path(), Vec::new(), 16);
    let hub = start(
        hub_dir.path(),
        vec![identity("edge-tok", "edge-pub", "monitor")],
        16,
    );
    let spoke_addr = spoke.http_address().unwrap();
    let hub_addr = hub.http_address().unwrap();

    // Link name `local` (any case) is reserved.
    for reserved in ["local", "LOCAL", "Local"] {
        let r = call(
            hub_addr,
            "POST",
            "/v1/cluster/links",
            "admin-tok",
            &[],
            Some(&json!({
                "name": reserved,
                "seed_urls": [format!("http://{spoke_addr}")],
                "environment": "staging"
            })),
        );
        assert_eq!(r.status, 400, "{reserved}: {}", r.text());
        assert_eq!(r.json()["error"]["code"], "invalid_link_name");
    }

    // Create a valid pulled link and a dial-in link.
    let r = call(
        hub_addr,
        "POST",
        "/v1/cluster/links",
        "admin-tok",
        &[],
        Some(&json!({
            "name": "spoke",
            "seed_urls": [format!("http://{spoke_addr}")],
            "environment": "staging"
        })),
    );
    assert_eq!(r.status, 200, "{}", r.text());
    let r = call(
        hub_addr,
        "POST",
        "/v1/cluster/links",
        "admin-tok",
        &[],
        Some(&json!({
            "name": "edge",
            "environment": "staging",
            "inbound_user": "edge-pub"
        })),
    );
    assert_eq!(r.status, 200, "{}", r.text());

    // Percent-encoded traversal and sibling prefix routes are blocked by the proxy.
    for (method, path, payload) in [
        ("GET", "/v1/apm/%2e%2e/cluster/catalog/sync", None),
        ("GET", "/v1/slos-evil", None),
        ("POST", "/v1/apm/synthetics-evil", Some(json!({}))),
    ] {
        let r = call(
            hub_addr,
            method,
            path,
            "admin-tok",
            &[("X-Spyd-Cluster", "spoke")],
            payload.as_ref(),
        );
        assert_eq!(r.status, 403, "{method} {path}: {}", r.text());
        assert_eq!(r.json()["error"]["code"], "route_not_proxied");
    }

    // Duplicate single-valued control headers are rejected with 400.
    let dup = call(
        hub_addr,
        "GET",
        "/v1/catalog",
        "admin-tok",
        &[("X-Spyd-Cluster", "spoke"), ("X-Spyd-Cluster", "spoke")],
        None,
    );
    assert_eq!(dup.status, 400, "{}", dup.text());
    assert_eq!(dup.json()["error"]["code"], "duplicate_header");

    // Enabling push security sync on a dial-in link is refused cleanly.
    let r = call(
        hub_addr,
        "PUT",
        "/v1/cluster/security/sync",
        "admin-tok",
        &[],
        Some(&json!({ "link": "edge", "enabled": true })),
    );
    assert_eq!(r.status, 400, "{}", r.text());
    let view = call(
        hub_addr,
        "GET",
        "/v1/cluster/security/sync",
        "admin-tok",
        &[],
        None,
    )
    .json();
    let edge_link = view["links"]
        .as_array()
        .unwrap()
        .iter()
        .find(|l| l["name"] == "edge")
        .unwrap();
    assert_eq!(edge_link["dial_in"], true);

    // An inbound publisher sending an oversized multi-line SSE payload is cut off.
    until("dial-in link is registered", || {
        fleet_cluster(hub_addr, "edge").is_some_and(|c| c["status"] == "waiting")
    });
    let mut raw = TcpStream::connect(hub_addr).unwrap();
    raw.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    write!(
        raw,
        "GET /v1/cluster/fleet/publish HTTP/1.1\r\nHost: {hub_addr}\r\nAuthorization: Bearer edge-tok\r\nX-Spyd-Cluster-Name: edge\r\n\r\n"
    )
    .unwrap();
    let mut reader = BufReader::new(raw.try_clone().unwrap());
    let mut status_line = String::new();
    reader.read_line(&mut status_line).unwrap();
    assert!(status_line.contains("200"), "{status_line}");
    loop {
        let mut h = String::new();
        reader.read_line(&mut h).unwrap();
        if h == "\r\n" || h.is_empty() {
            break;
        }
    }
    let _ = raw.write_all(b"event: telemetry\n");
    let big_line = format!("data: {}\n", "x".repeat(64 * 1024));
    for _ in 0..20 {
        if raw.write_all(big_line.as_bytes()).is_err() {
            break;
        }
    }
    let _ = raw.flush();
    until("oversized publisher was disconnected with error", || {
        fleet_cluster(hub_addr, "edge").is_some_and(|c| {
            c["status"] == "reconnecting"
                && c["last_error"]
                    .as_str()
                    .is_some_and(|err| err.contains("too large"))
        })
    });

    hub.shutdown();
    spoke.shutdown();
}
