//! The load balancer against real servers.
//!
//! Two databases on two loopback ports behind one balancer: a client that
//! connects to the balancer is sent to one of them, its query runs there, and
//! the answer comes back through the proxy unchanged. Nothing is mocked — the
//! frames are the real protocol and the sockets are real.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::time::Duration;

use spyd_core::config::{NetworkConfig, SpydConfig};
use spyd_query::Database;
use spyd_server::balancer::{BackendConfig, BalancerConfig};
use spyd_server::protocol::{
    Request, Response, decode_response, encode_request, read_frame, write_frame,
};
use spyd_server::{ClientIdentity, Server, ServerConfig};
use tempfile::TempDir;

fn configuration(directory: &std::path::Path) -> SpydConfig {
    let mut configuration = SpydConfig::default();
    configuration.storage.data_dir = directory.to_path_buf();
    configuration.network = NetworkConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        max_connections: 16,
        ..NetworkConfig::default()
    };
    configuration
}

/// One server, holding a collection that names which backend it is.
fn start_server(
    directory: &std::path::Path,
    name: &str,
    token: &str,
) -> (spyd_server::ServerHandle, u16) {
    let database = Arc::new(Database::open(&configuration(directory)).unwrap());
    database
        .execute("create collection origin { id: u64 primary, server: text }")
        .unwrap();
    database
        .execute(&format!("origin | insert {{ id: 1, server: \"{name}\" }}"))
        .unwrap();
    let server_config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        tokens: vec![ClientIdentity {
            token: token.to_owned(),
            user: "tester".to_owned(),
            roles: vec!["reader".to_owned()],
            tenant: None,
            attributes: Default::default(),
        }],
        idle_timeout: Duration::from_secs(5),
        ..ServerConfig::default()
    };
    database
        .execute("create role reader { grant select on collection(origin) }")
        .unwrap();
    let handle = Server::start(
        Arc::clone(&database),
        configuration(directory),
        server_config,
    )
    .unwrap();
    let port = handle.address().port();
    // The database must outlive the handle, so it is leaked into the handle's
    // process: a test binary that drops it would close the store underneath.
    std::mem::forget(database);
    (handle, port)
}

fn query(address: std::net::SocketAddr, token: &str, sql: &str) -> Response {
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let authenticated = send(
        &mut stream,
        &Request::Authenticate {
            token: token.to_owned(),
        },
    );
    assert!(
        matches!(authenticated, Response::Authenticated { .. }),
        "{authenticated:?}"
    );
    send(
        &mut stream,
        &Request::Query {
            id: 1,
            sql: sql.to_owned(),
            parameters: Vec::new(),
        },
    )
}

fn send(stream: &mut TcpStream, request: &Request) -> Response {
    let body = encode_request(request).unwrap();
    write_frame(stream, &body).unwrap();
    let body = read_frame(stream, 1024 * 1024).unwrap();
    decode_response(&body).unwrap()
}

fn rows(response: Response) -> Vec<Vec<String>> {
    match response {
        Response::Result { rows, .. } => rows
            .into_iter()
            .map(|row| {
                row.into_iter()
                    .map(|value| match value {
                        spyd_core::types::datum::Value::Text(text) => text.to_string(),
                        other => format!("{other:?}"),
                    })
                    .collect()
            })
            .collect(),
        other => panic!("not a result: {other:?}"),
    }
}

#[test]
fn the_balancer_sends_clients_to_both_backends() {
    // Both backends are given the same token, which is what an operator with a
    // shared credential table does; a proxy that does not parse SpydWire could
    // not translate one backend's credential to another's, and that limit is
    // stated in the module's documentation rather than hidden here.
    let first = TempDir::new().unwrap();
    let second = TempDir::new().unwrap();
    let (_one, one) = start_server(first.path(), "one", "shared");
    let (_two, two) = start_server(second.path(), "two", "shared");
    let balancer = spyd_server::balancer::start(BalancerConfig::new(
        "127.0.0.1:0",
        vec![
            BackendConfig::new("one", format!("127.0.0.1:{one}")),
            BackendConfig::new("two", format!("127.0.0.1:{two}")),
        ],
    ))
    .unwrap();
    let address = balancer.address();

    // Six clients, each on its own connection and closed after one query, so
    // the least-active rule alternates: one, two, one, two, one, two.
    let mut origins = Vec::new();
    for _ in 0..6 {
        let answer = query(address, "shared", "origin | pick server");
        let served = rows(answer);
        assert_eq!(served.len(), 1, "each client got one row");
        origins.push(served[0][0].clone());
    }
    assert!(
        origins.contains(&"one".to_owned()),
        "the first backend answered: {origins:?}"
    );
    assert!(
        origins.contains(&"two".to_owned()),
        "the second backend answered: {origins:?}"
    );
    assert_eq!(
        origins.iter().filter(|name| *name == "one").count(),
        3,
        "an even split, because each connection closes before the next opens: {origins:?}"
    );

    let state = balancer.state();
    assert_eq!(state.accepted, 6, "the balancer accepted every client");
    assert_eq!(
        state
            .backends
            .iter()
            .map(|backend| backend.chosen)
            .sum::<u64>(),
        6,
        "and sent every one to a backend"
    );
    for backend in &state.backends {
        assert!(backend.healthy, "{} is healthy", backend.name);
    }
    // The proxy's connection count falls when its own read loop sees the close,
    // which happens just after the client's last read returns. Waiting for it is
    // the honest check: asserting it immediately would be a race, not a test.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while std::time::Instant::now() < deadline {
        if balancer
            .state()
            .backends
            .iter()
            .all(|backend| backend.connections == 0)
        {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    for backend in &balancer.state().backends {
        assert_eq!(
            backend.connections, 0,
            "{} holds no connection once the clients' closes are seen",
            backend.name
        );
    }
}

#[test]
fn a_dead_backend_is_skipped_rather_than_handed_to_a_client() {
    // A port nothing listens on, and a real server behind it: the balancer must
    // send the client to the server rather than failing the connection.
    let directory = TempDir::new().unwrap();
    let (_handle, live) = start_server(directory.path(), "live", "token");
    let dead = {
        // Reserve a port, then release it, so nothing is listening there.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().port()
    };
    let balancer = spyd_server::balancer::start(BalancerConfig::new(
        "127.0.0.1:0",
        vec![
            // The dead one is first, so the balancer's first choice fails.
            BackendConfig::new("dead", format!("127.0.0.1:{dead}")),
            BackendConfig::new("live", format!("127.0.0.1:{live}")),
        ],
    ))
    .unwrap();
    let answer = query(balancer.address(), "token", "origin | pick server");
    assert_eq!(
        rows(answer),
        vec![vec!["live".to_owned()]],
        "the client was served by the backend that is up"
    );
    let state = balancer.state();
    let dead_state = state
        .backends
        .iter()
        .find(|backend| backend.name == "dead")
        .unwrap();
    assert!(!dead_state.healthy, "the dead backend is marked down");
    assert_eq!(state.failed_connections, 0, "the client was not failed");
    assert_eq!(
        state
            .backends
            .iter()
            .find(|backend| backend.name == "live")
            .unwrap()
            .chosen,
        1,
        "the live backend took it"
    );
}

#[test]
fn a_balancer_with_no_reachable_backend_closes_the_client() {
    let dead = {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().port()
    };
    let balancer = spyd_server::balancer::start(BalancerConfig {
        health_interval: Duration::ZERO,
        ..BalancerConfig::new(
            "127.0.0.1:0",
            vec![BackendConfig::new("dead", format!("127.0.0.1:{dead}"))],
        )
    })
    .unwrap();
    let mut stream = TcpStream::connect(balancer.address()).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    // The balancer closes the client rather than leaving it waiting, so a read
    // answers end-of-stream instead of a timeout.
    let mut buffer = [0u8; 1];
    let read = stream.read(&mut buffer);
    assert!(
        matches!(read, Ok(0) | Err(_)),
        "the client was closed rather than left hanging: {read:?}"
    );
    assert_eq!(balancer.state().failed_connections, 1);
}

#[test]
fn every_byte_of_a_large_answer_crosses_the_proxy() {
    // The copy loop is what makes this a proxy rather than a connection
    // forwarder, so a body larger than one buffer must arrive whole.
    let directory = TempDir::new().unwrap();
    let database = Arc::new(Database::open(&configuration(directory.path())).unwrap());
    database
        .execute("create collection payload { id: u64 primary, body: text }")
        .unwrap();
    let body = "x".repeat(200 * 1024);
    database
        .execute_with(
            "payload | insert [{ id: $1, body: $2 }]",
            &[
                spyd_core::types::datum::Value::U64(1),
                spyd_core::types::datum::Value::Text(body.as_str().into()),
            ],
        )
        .unwrap();
    let server_config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        tokens: vec![ClientIdentity {
            token: "token".to_owned(),
            user: "tester".to_owned(),
            roles: vec!["reader".to_owned()],
            tenant: None,
            attributes: Default::default(),
        }],
        idle_timeout: Duration::from_secs(5),
        max_frame_bytes: 8 * 1024 * 1024,
        ..ServerConfig::default()
    };
    database
        .execute("create role reader { grant select on collection(payload) }")
        .unwrap();
    let handle = Server::start(
        Arc::clone(&database),
        configuration(directory.path()),
        server_config,
    )
    .unwrap();
    let port = handle.address().port();
    std::mem::forget(database);
    let balancer = spyd_server::balancer::start(BalancerConfig::new(
        "127.0.0.1:0",
        vec![BackendConfig::new("one", format!("127.0.0.1:{port}"))],
    ))
    .unwrap();
    let answer = query(balancer.address(), "token", "payload | pick body");
    let body_back = rows(answer);
    assert_eq!(body_back.len(), 1);
    assert_eq!(
        body_back[0][0].len(),
        body.len(),
        "the whole body crossed the proxy"
    );
}

#[test]
fn the_metrics_endpoint_reports_every_backend() {
    // The point of the endpoint is that an operator can ask which replica is
    // unhealthy, so the assertion is on a per-backend series rather than on a
    // total that a single-server deployment would produce anyway.
    let first = TempDir::new().unwrap();
    let second = TempDir::new().unwrap();
    let (_one, one) = start_server(first.path(), "one", "shared");
    let (_two, two) = start_server(second.path(), "two", "shared");
    let balancer = spyd_server::balancer::start(BalancerConfig {
        metrics_listen: Some("127.0.0.1:0".to_owned()),
        ..BalancerConfig::new(
            "127.0.0.1:0",
            vec![
                BackendConfig::new("one", format!("127.0.0.1:{one}")),
                BackendConfig::new("two", format!("127.0.0.1:{two}")),
            ],
        )
    })
    .unwrap();
    let metrics = balancer.metrics_address().expect("a metrics address");

    // Drive one client through the proxy so the counters are not all zero.
    let address = balancer.address();
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let authenticated = send(
        &mut stream,
        &Request::Authenticate {
            token: "shared".to_owned(),
        },
    );
    assert!(
        matches!(authenticated, Response::Authenticated { .. }),
        "{authenticated:?}"
    );

    let mut http = TcpStream::connect(metrics).unwrap();
    http.set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    http.write_all(b"GET /metrics HTTP/1.1\r\nhost: localhost\r\n\r\n")
        .unwrap();
    let mut body = String::new();
    http.read_to_string(&mut body).unwrap();

    assert!(body.starts_with("HTTP/1.1 200 OK"), "{body}");
    assert!(
        body.contains("spyd_backend_healthy{backend=\"one\""),
        "one's health is not reported:\n{body}"
    );
    assert!(
        body.contains("spyd_backend_healthy{backend=\"two\""),
        "two's health is not reported:\n{body}"
    );
    assert!(
        body.contains("spyd_balancer_clients_total 1"),
        "the accepted count is not reported:\n{body}"
    );
    assert!(
        body.contains("# TYPE spyd_backend_connections gauge"),
        "the series has no type:\n{body}"
    );

    // An unknown route is not a 200, so a scrape of a typo does not silently
    // look healthy.
    let mut http = TcpStream::connect(metrics).unwrap();
    http.set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    http.write_all(b"GET /nope HTTP/1.1\r\nhost: localhost\r\n\r\n")
        .unwrap();
    let mut body = String::new();
    http.read_to_string(&mut body).unwrap();
    assert!(body.starts_with("HTTP/1.1 404"), "{body}");
}
