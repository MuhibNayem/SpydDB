//! End-to-end tests for the HTTP query API over real loopback sockets.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use spyd_core::config::{NetworkConfig, SpydConfig};
use spyd_query::Database;
use spyd_server::{ClientIdentity, Databases, Server, ServerConfig};
use tempfile::TempDir;

fn engine(directory: &Path) -> SpydConfig {
    let mut configuration = SpydConfig::default();
    configuration.storage.data_dir = directory.join("store");
    configuration.network = NetworkConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        max_connections: 32,
        ..NetworkConfig::default()
    };
    configuration
}

fn database(directory: &Path) -> Arc<Database> {
    let database = Database::open(&engine(directory)).unwrap();
    database
        .execute("create collection items { id: u64 primary, value: i64 }")
        .unwrap();
    database
        .execute("create role reader { grant select on collection(items) }")
        .unwrap();
    database
        .execute("create role writer { grant select on collection(items) grant insert on collection(items) }")
        .unwrap();
    database
        .execute("create role admin { grant all on database(*) grant all on system(*) }")
        .unwrap();
    database
        .execute("items | insert [{ id: 1, value: 10 }, { id: 2, value: 20 }]")
        .unwrap();
    Arc::new(database)
}

fn identity(token: &str, user: &str, roles: &[&str]) -> ClientIdentity {
    ClientIdentity {
        token: token.to_owned(),
        user: user.to_owned(),
        roles: roles.iter().map(|role| (*role).to_owned()).collect(),
        tenant: None,
        attributes: Default::default(),
    }
}

fn start(directory: &Path, configuration: ServerConfig) -> spyd_server::ServerHandle {
    Server::start(database(directory), engine(directory), configuration).unwrap()
}

fn address(handle: &spyd_server::ServerHandle) -> SocketAddr {
    handle.http_address().expect("the HTTP listener is running")
}

struct RawResponse {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl RawResponse {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    fn json(&self) -> serde_json::Value {
        serde_json::from_slice(&self.body).unwrap_or_else(|error| {
            panic!(
                "the response is not JSON ({error}): {}",
                String::from_utf8_lossy(&self.body)
            )
        })
    }
}

fn send(address: SocketAddr, request: &str) -> RawResponse {
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream.write_all(request.as_bytes()).unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap();
    parse(&raw)
}

fn parse(raw: &[u8]) -> RawResponse {
    let boundary = raw
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .unwrap_or_else(|| panic!("no header boundary in {}", String::from_utf8_lossy(raw)));
    let head = std::str::from_utf8(&raw[..boundary]).unwrap();
    let mut lines = head.split("\r\n");
    let status = lines
        .next()
        .unwrap()
        .split(' ')
        .nth(1)
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let headers = lines
        .filter_map(|line| {
            line.split_once(": ")
                .map(|(name, value)| (name.to_ascii_lowercase(), value.to_owned()))
        })
        .collect();
    RawResponse {
        status,
        headers,
        body: raw[boundary + 4..].to_vec(),
    }
}

fn post_query(address: SocketAddr, token: Option<&str>, body: &str) -> RawResponse {
    let authorization = token
        .map(|token| format!("Authorization: Bearer {token}\r\n"))
        .unwrap_or_default();
    let request = format!(
        "POST /v1/query HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n{authorization}\r\n{body}",
        body.len()
    );
    send(address, &request)
}

fn get(address: SocketAddr, path: &str) -> RawResponse {
    send(
        address,
        &format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"),
    )
}

fn get_in_database(address: SocketAddr, path: &str, database: &str, token: &str) -> RawResponse {
    send(
        address,
        &format!(
            "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
             Authorization: Bearer {token}\r\nX-Spyd-Database: {database}\r\n\r\n"
        ),
    )
}

fn post_query_in_database(
    address: SocketAddr,
    token: &str,
    database: &str,
    body: &str,
) -> RawResponse {
    send(
        address,
        &format!(
            "POST /v1/query HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\nConnection: close\r\nAuthorization: Bearer {token}\r\n\
             X-Spyd-Database: {database}\r\n\r\n{body}",
            body.len()
        ),
    )
}

fn post_json(address: SocketAddr, path: &str, token: Option<&str>, body: &str) -> RawResponse {
    let authorization = token
        .map(|token| format!("Authorization: Bearer {token}\r\n"))
        .unwrap_or_default();
    let request = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n{authorization}\r\n{body}",
        body.len()
    );
    send(address, &request)
}

fn delete(address: SocketAddr, path: &str, token: Option<&str>) -> RawResponse {
    let authorization = token
        .map(|token| format!("Authorization: Bearer {token}\r\n"))
        .unwrap_or_default();
    send(
        address,
        &format!(
            "DELETE {path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\n\
             Connection: close\r\n{authorization}\r\n"
        ),
    )
}

fn configuration(tokens: Vec<ClientIdentity>) -> ServerConfig {
    ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        tokens,
        http_bind: Some("127.0.0.1:0".to_owned()),
        idle_timeout: Duration::from_secs(2),
        ..ServerConfig::default()
    }
}

#[test]
fn health_is_unauthenticated_and_the_query_surface_is_not() {
    let directory = TempDir::new().unwrap();
    let handle = start(
        directory.path(),
        configuration(vec![identity("correct-horse", "reader", &["reader"])]),
    );
    let address = address(&handle);

    let health = get(address, "/v1/health");
    assert_eq!(health.status, 200);
    assert_eq!(health.json()["status"], "ok");
    assert_eq!(health.json()["storage"], "ok");
    assert!(health.header("x-request-id").is_some());

    let refused = post_query(address, None, r#"{"sql":"items | count"}"#);
    assert_eq!(refused.status, 401);
    assert_eq!(
        refused.header("www-authenticate"),
        Some("Bearer realm=\"spyddb\"")
    );
    assert_eq!(refused.json()["error"]["code"], "authentication_failed");
    handle.shutdown();
}

#[test]
fn an_authenticated_query_returns_tagged_values_and_parameters() {
    let directory = TempDir::new().unwrap();
    let handle = start(
        directory.path(),
        configuration(vec![identity("correct-horse", "reader", &["reader"])]),
    );
    let address = address(&handle);

    let counted = post_query(address, Some("correct-horse"), r#"{"sql":"items | count"}"#);
    assert_eq!(
        counted.status,
        200,
        "{}",
        String::from_utf8_lossy(&counted.body)
    );
    let body = counted.json();
    assert_eq!(body["rows"], serde_json::json!([[2]]));
    assert_eq!(body["columns"][0]["name"], "count");
    assert!(counted.header("x-spyd-query-id").is_some());

    let bound = post_query(
        address,
        Some("correct-horse"),
        r#"{"sql":"items | where id == $1 | pick value","parameters":[{"U64":2}]}"#,
    );
    assert_eq!(bound.status, 200);
    assert_eq!(bound.json()["rows"], serde_json::json!([[20]]));
    handle.shutdown();
}

#[test]
fn a_wrong_token_is_refused_and_throttled_per_peer() {
    let directory = TempDir::new().unwrap();
    let mut configuration = configuration(vec![identity("correct-horse", "reader", &["reader"])]);
    configuration.auth_failure_limit = 2;
    configuration.auth_failure_window = Duration::from_secs(60);
    let handle = start(directory.path(), configuration);
    let address = address(&handle);

    for _ in 0..2 {
        let refused = post_query(address, Some("wrong"), r#"{"sql":"items | count"}"#);
        assert_eq!(refused.status, 401);
    }
    let throttled = post_query(address, Some("wrong"), r#"{"sql":"items | count"}"#);
    assert_eq!(throttled.status, 429);
    assert_eq!(throttled.json()["error"]["code"], "too_many_attempts");
    assert!(throttled.header("retry-after").is_some());
    handle.shutdown();
}

#[test]
fn permissions_and_query_errors_map_to_stable_status_codes() {
    let directory = TempDir::new().unwrap();
    let handle = start(
        directory.path(),
        configuration(vec![
            identity("reader-token", "reader", &["reader"]),
            identity("stranger-token", "stranger", &["stranger"]),
        ]),
    );
    let address = address(&handle);

    let denied = post_query(
        address,
        Some("stranger-token"),
        r#"{"sql":"items | count"}"#,
    );
    assert_eq!(denied.status, 403);
    assert_eq!(denied.json()["error"]["code"], "permission_denied");

    let invalid = post_query(
        address,
        Some("reader-token"),
        r#"{"sql":"items | nonsense"}"#,
    );
    assert_eq!(invalid.status, 400);
    assert_eq!(invalid.json()["error"]["code"], "query_error");
    assert!(invalid.json()["request_id"].is_string());
    assert!(invalid.header("x-request-id").is_some());
    handle.shutdown();
}

#[test]
fn malformed_bodies_and_framing_are_refused_before_execution() {
    let directory = TempDir::new().unwrap();
    let handle = start(
        directory.path(),
        configuration(vec![identity("token", "reader", &["reader"])]),
    );
    let address = address(&handle);

    let json = post_query(address, Some("token"), "not-json");
    assert_eq!(json.status, 400);
    assert_eq!(json.json()["error"]["code"], "invalid_json");

    let empty = post_query(address, Some("token"), r#"{"sql":"   "}"#);
    assert_eq!(empty.status, 400);
    assert_eq!(empty.json()["error"]["code"], "invalid_request");

    let unknown = post_query(
        address,
        Some("token"),
        r#"{"sql":"items | count","typo":true}"#,
    );
    assert_eq!(unknown.status, 400);
    assert_eq!(unknown.json()["error"]["code"], "invalid_json");

    let type_error = post_query(
        address,
        Some("token"),
        r#"{"sql":"items | count","parameters":[{"Nope":1}]}"#,
    );
    assert_eq!(type_error.status, 400);

    let media = send(
        address,
        "POST /v1/query HTTP/1.1\r\nHost: localhost\r\nContent-Type: text/plain\r\n\
         Content-Length: 2\r\nConnection: close\r\nAuthorization: Bearer token\r\n\r\n{}",
    );
    assert_eq!(media.status, 415);

    let chunked = send(
        address,
        "POST /v1/query HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         Transfer-Encoding: chunked\r\nConnection: close\r\nAuthorization: Bearer token\r\n\r\n0\r\n\r\n",
    );
    assert_eq!(chunked.status, 501);

    let duplicate = send(
        address,
        "POST /v1/query HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         Content-Length: 2\r\nContent-Length: 2\r\nConnection: close\r\n\
         Authorization: Bearer token\r\n\r\n{}",
    );
    assert_eq!(duplicate.status, 400);

    let duplicate_auth = send(
        address,
        "POST /v1/query HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         Content-Length: 2\r\nConnection: close\r\nAuthorization: Bearer a\r\n\
         Authorization: Bearer b\r\n\r\n{}",
    );
    assert_eq!(duplicate_auth.status, 400);
    assert_eq!(duplicate_auth.json()["error"]["code"], "duplicate_header");

    let no_host = send(
        address,
        "GET /v1/health HTTP/1.1\r\nConnection: close\r\n\r\n",
    );
    assert_eq!(no_host.status, 400);

    let version = send(
        address,
        "GET /v1/health HTTP/2.0\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert_eq!(version.status, 505);
    handle.shutdown();
}

#[test]
fn an_oversized_body_is_refused_without_reading_it() {
    let directory = TempDir::new().unwrap();
    let mut configuration = configuration(vec![identity("token", "reader", &["reader"])]);
    configuration.http_max_body_bytes = 64;
    let handle = start(directory.path(), configuration);
    let address = address(&handle);

    let response = send(
        address,
        "POST /v1/query HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
         Content-Length: 1000000\r\nConnection: close\r\nAuthorization: Bearer token\r\n\r\n",
    );
    assert_eq!(response.status, 413);
    assert_eq!(response.json()["error"]["code"], "body_too_large");
    handle.shutdown();
}

#[test]
fn an_oversized_response_is_refused_with_an_error() {
    let directory = TempDir::new().unwrap();
    let mut configuration = configuration(vec![identity("token", "reader", &["reader"])]);
    configuration.http_max_response_bytes = 64;
    let handle = start(directory.path(), configuration);
    let address = address(&handle);

    let response = post_query(address, Some("token"), r#"{"sql":"items | sort id"}"#);
    assert_eq!(response.status, 413);
    assert_eq!(response.json()["error"]["code"], "response_too_large");
    assert!(response.json()["query_id"].is_u64());
    handle.shutdown();
}

#[test]
fn routes_methods_and_headers_are_strict() {
    let directory = TempDir::new().unwrap();
    let handle = start(
        directory.path(),
        configuration(vec![identity("token", "reader", &["reader"])]),
    );
    let address = address(&handle);

    let missing = send(
        address,
        "GET /v1/nothing HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
         Authorization: Bearer token\r\n\r\n",
    );
    assert_eq!(missing.status, 404);
    assert_eq!(missing.json()["error"]["code"], "not_found");

    let method = send(
        address,
        "GET /v1/query HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
         Authorization: Bearer token\r\n\r\n",
    );
    assert_eq!(method.status, 405);
    assert_eq!(method.header("allow"), Some("POST"));

    let head = send(
        address,
        "HEAD /v1/health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert_eq!(head.status, 200);
    assert!(head.body.is_empty());
    assert!(head.header("content-length").is_some());
    assert!(head.header("content-security-policy").is_some());
    assert!(head.header("strict-transport-security").is_none());

    let request_id = send(
        address,
        "GET /v1/health HTTP/1.1\r\nHost: localhost\r\nX-Request-Id: trace-123\r\n\
         Connection: close\r\n\r\n",
    );
    assert_eq!(request_id.header("x-request-id"), Some("trace-123"));
    handle.shutdown();
}

#[test]
fn cors_is_off_by_default_and_opt_in_when_configured() {
    let directory = TempDir::new().unwrap();
    let handle = start(
        directory.path(),
        configuration(vec![identity("token", "reader", &["reader"])]),
    );
    let address = self::address(&handle);
    let plain = post_query(address, Some("token"), r#"{"sql":"items | count"}"#);
    assert!(plain.header("access-control-allow-origin").is_none());
    handle.shutdown();

    let mut configuration = configuration(vec![identity("token", "reader", &["reader"])]);
    configuration.http_cors_origins = vec!["https://app.example".to_owned()];
    let handle = start(&directory.path().join("cors"), configuration);
    let cors_address = self::address(&handle);
    let preflight = send(
        cors_address,
        "OPTIONS /v1/query HTTP/1.1\r\nHost: localhost\r\nOrigin: https://app.example\r\n\
         Access-Control-Request-Method: POST\r\nConnection: close\r\n\r\n",
    );
    assert_eq!(preflight.status, 204);
    assert_eq!(
        preflight.header("access-control-allow-origin"),
        Some("https://app.example")
    );
    assert_eq!(
        preflight.header("access-control-allow-methods"),
        Some("GET, POST, DELETE, OPTIONS")
    );

    let denied = send(
        cors_address,
        "OPTIONS /v1/query HTTP/1.1\r\nHost: localhost\r\nOrigin: https://evil.example\r\n\
         Access-Control-Request-Method: POST\r\nConnection: close\r\n\r\n",
    );
    assert_eq!(denied.status, 403);

    let body = r#"{"sql":"items | count"}"#;
    let query = send(
        cors_address,
        &format!(
            "POST /v1/query HTTP/1.1\r\nHost: localhost\r\nOrigin: https://app.example\r\n\
             Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\
             Authorization: Bearer token\r\n\r\n{body}",
            body.len()
        ),
    );
    assert_eq!(query.status, 200);
    assert_eq!(
        query.header("access-control-allow-origin"),
        Some("https://app.example")
    );
    assert_eq!(query.header("vary"), Some("Origin"));
    handle.shutdown();
}

#[test]
fn keep_alive_serves_multiple_requests_on_one_connection() {
    let directory = TempDir::new().unwrap();
    let handle = start(
        directory.path(),
        configuration(vec![identity("token", "reader", &["reader"])]),
    );
    let address = address(&handle);
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    for _ in 0..2 {
        let body = r#"{"sql":"items | count"}"#;
        let request = format!(
            "POST /v1/query HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\nAuthorization: Bearer token\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(request.as_bytes()).unwrap();
        let mut head = Vec::new();
        let mut byte = [0u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            stream.read_exact(&mut byte).unwrap();
            head.push(byte[0]);
        }
        let head = String::from_utf8(head).unwrap();
        assert!(head.starts_with("HTTP/1.1 200"), "{head}");
        let length = head
            .lines()
            .find_map(|line| line.strip_prefix("Content-Length: "))
            .unwrap()
            .parse::<usize>()
            .unwrap();
        let mut body = vec![0u8; length];
        stream.read_exact(&mut body).unwrap();
    }
    handle.shutdown();
}

#[test]
fn drain_stops_the_http_listener() {
    let directory = TempDir::new().unwrap();
    let mut configuration = configuration(vec![identity("token", "reader", &["reader"])]);
    configuration.idle_timeout = Duration::from_millis(200);
    let handle = start(directory.path(), configuration);
    let address = address(&handle);
    assert!(TcpStream::connect(address).is_ok());
    handle.drain();
    assert!(TcpStream::connect(address).is_err());
    handle.shutdown();
}

#[test]
fn the_server_counts_http_requests_in_its_metrics() {
    let directory = TempDir::new().unwrap();
    let handle = start(
        directory.path(),
        configuration(vec![identity("token", "reader", &["reader"])]),
    );
    let address = address(&handle);
    let _ = get(address, "/v1/health");
    let _ = post_query(address, Some("token"), r#"{"sql":"items | count"}"#);
    let snapshot = handle.metrics();
    assert!(snapshot.http_requests_total >= 2);
    assert_eq!(snapshot.http_requests_failed_total, 0);
    handle.shutdown();
}

#[test]
fn a_plaintext_non_loopback_http_bind_is_refused() {
    let directory = TempDir::new().unwrap();
    let mut configuration = configuration(vec![identity("token", "reader", &["reader"])]);
    configuration.http_bind = Some("0.0.0.0:0".to_owned());
    let error = Server::start(
        database(directory.path()),
        engine(directory.path()),
        configuration,
    )
    .err()
    .expect("plaintext off loopback must be refused");
    assert!(error.to_string().contains("loopback"), "{error}");
}

#[test]
fn the_http_api_runs_over_tls() {
    let directory = TempDir::new().unwrap();
    let certificates = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let certificate_path = directory.path().join("server.crt");
    let key_path = directory.path().join("server.key");
    std::fs::write(&certificate_path, certificates.cert.pem()).unwrap();
    std::fs::write(&key_path, certificates.key_pair.serialize_pem()).unwrap();

    let mut engine = engine(directory.path());
    engine.network.tls_enabled = true;
    engine.network.tls_cert_path = Some(certificate_path.display().to_string());
    engine.network.tls_key_path = Some(key_path.display().to_string());
    let handle = Server::start(
        database(directory.path()),
        engine,
        configuration(vec![identity("token", "reader", &["reader"])]),
    )
    .unwrap();

    let mut roots = rustls::RootCertStore::empty();
    roots.add(certificates.cert.der().clone()).unwrap();
    let client = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let server_name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
    let stream = TcpStream::connect(address(&handle)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let connection = rustls::ClientConnection::new(Arc::new(client), server_name).unwrap();
    let mut stream = rustls::StreamOwned::new(connection, stream);
    stream
        .write_all(b"GET /v1/health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap();
    let response = parse(&raw);
    assert_eq!(response.status, 200);
    assert_eq!(response.json()["status"], "ok");
    assert!(response.header("strict-transport-security").is_some());
    handle.shutdown();
}

#[test]
fn a_request_that_never_completes_is_closed_at_the_deadline() {
    let directory = TempDir::new().unwrap();
    let mut configuration = configuration(vec![identity("token", "reader", &["reader"])]);
    configuration.http_request_timeout = Duration::from_millis(300);
    let handle = start(directory.path(), configuration);
    let address = address(&handle);
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    let started = Instant::now();
    stream
        .write_all(b"POST /v1/query HTTP/1.1\r\nHost: localhost\r\n")
        .unwrap();
    let mut buffer = [0u8; 32];
    let read = stream.read(&mut buffer).unwrap_or(0);
    assert_eq!(read, 0, "the server must close an incomplete request");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "the request deadline did not apply"
    );
    handle.shutdown();
}

#[test]
fn cancellation_of_an_unknown_query_is_a_404() {
    let directory = TempDir::new().unwrap();
    let handle = start(
        directory.path(),
        configuration(vec![identity("token", "reader", &["reader"])]),
    );
    let address = address(&handle);
    let response = send(
        address,
        "POST /v1/cancel/999 HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\n\
         Connection: close\r\nAuthorization: Bearer token\r\n\r\n",
    );
    assert_eq!(response.status, 404);
    assert_eq!(response.json()["query_id"], 999);
    handle.shutdown();
}

#[test]
fn a_client_may_choose_the_query_identifier_it_will_cancel() {
    let directory = TempDir::new().unwrap();
    let handle = start(
        directory.path(),
        configuration(vec![identity("token", "reader", &["reader"])]),
    );
    let address = address(&handle);
    let chosen = post_query(
        address,
        Some("token"),
        r#"{"sql":"items | count","query_id":424242}"#,
    );
    assert_eq!(chosen.status, 200);
    assert_eq!(chosen.json()["query_id"], 424242);
    let zero = post_query(
        address,
        Some("token"),
        r#"{"sql":"items | count","query_id":0}"#,
    );
    assert_eq!(zero.status, 400);
    assert_eq!(zero.json()["error"]["code"], "invalid_request");
    handle.shutdown();
}

#[test]
fn the_database_header_selects_a_database() {
    let directory = TempDir::new().unwrap();
    let first = database(directory.path());
    let second = database(&directory.path().join("second"));
    second
        .execute("create collection extra { id: u64 primary, value: i64 }")
        .unwrap();
    let databases = Databases::new("first", first).with("second", second);
    let handle = Server::start_with_databases(
        databases,
        engine(directory.path()),
        configuration(vec![identity("admin-token", "admin", &["admin"])]),
    )
    .unwrap();
    let address = address(&handle);

    let default = post_query(address, Some("admin-token"), r#"{"sql":"items | count"}"#);
    assert_eq!(default.status, 200);
    assert_eq!(default.json()["rows"], serde_json::json!([[2]]));

    let selected = post_query_in_database(
        address,
        "admin-token",
        "second",
        r#"{"sql":"items | count"}"#,
    );
    assert_eq!(selected.status, 200);
    assert_eq!(selected.json()["rows"], serde_json::json!([[2]]));

    let catalog = get_in_database(address, "/v1/catalog", "second", "admin-token");
    assert_eq!(catalog.status, 200);
    assert_eq!(catalog.json()["collections"].as_array().unwrap().len(), 2);

    let unknown = post_query_in_database(
        address,
        "admin-token",
        "missing",
        r#"{"sql":"items | count"}"#,
    );
    assert_eq!(unknown.status, 404);
    assert_eq!(unknown.json()["error"]["code"], "database_not_found");
    handle.shutdown();
}

#[test]
fn the_catalog_lists_only_the_collections_the_session_may_select() {
    let directory = TempDir::new().unwrap();
    let database = database(directory.path());
    database
        .execute("create collection hidden { id: u64 primary, value: i64 }")
        .unwrap();
    let handle = Server::start(
        Arc::clone(&database),
        engine(directory.path()),
        configuration(vec![identity("token", "reader", &["reader"])]),
    )
    .unwrap();
    let address = address(&handle);

    let unauth = send(
        address,
        "GET /v1/catalog HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    );
    assert_eq!(unauth.status, 401);

    let response = send(
        address,
        "GET /v1/catalog HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
         Authorization: Bearer token\r\n\r\n",
    );
    assert_eq!(response.status, 200);
    let body = response.json();
    let collections = body["collections"].as_array().unwrap();
    assert_eq!(collections.len(), 1, "{body}");
    assert_eq!(collections[0]["name"], "items");
    let fields = collections[0]["fields"].as_array().unwrap();
    let id = fields
        .iter()
        .find(|field| field["name"] == "id")
        .expect("the id field");
    assert_eq!(id["data_type"], "U64");
    assert_eq!(id["primary_key"], true);
    let value = fields
        .iter()
        .find(|field| field["name"] == "value")
        .expect("the value field");
    assert_eq!(value["primary_key"], false);
    assert_eq!(value["nullable"], true);
    handle.shutdown();
}

#[test]
fn values_round_trip_through_the_http_contract() {
    let directory = TempDir::new().unwrap();
    let database = database(directory.path());
    let written = database
        .execute(r#"items | insert { id: 3, value: 30 } | returning id, value"#)
        .unwrap();
    assert_eq!(
        written
            .columns
            .iter()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>(),
        vec!["id", "value"]
    );
    let handle = Server::start(
        Arc::clone(&database),
        engine(directory.path()),
        configuration(vec![
            identity("token", "reader", &["reader"]),
            identity("writer-token", "writer", &["writer"]),
        ]),
    )
    .unwrap();
    let address = address(&handle);
    let response = post_query(
        address,
        Some("token"),
        r#"{"sql":"items | where id >= $1 | sort id | pick id, value","parameters":[{"U64":2}]}"#,
    );
    assert_eq!(response.status, 200);
    assert_eq!(
        response.json()["rows"],
        serde_json::json!([[2, 20], [3, 30]])
    );
    let written = post_query(
        address,
        Some("writer-token"),
        r#"{"sql":"items | insert { id: 4, value: 40 } | returning id, value"}"#,
    );
    assert_eq!(written.status, 200);
    assert_eq!(
        written.json()["columns"],
        serde_json::json!([
            {"name": "id", "data_type": "U64"},
            {"name": "value", "data_type": "I64"}
        ])
    );
    assert_eq!(written.json()["rows"], serde_json::json!([[4, 40]]));
    handle.shutdown();
}

#[test]
fn prepared_reads_reuse_the_plan_and_close() {
    let directory = TempDir::new().unwrap();
    let handle = start(
        directory.path(),
        configuration(vec![identity("reader-token", "reader", &["reader"])]),
    );
    let address = address(&handle);
    let prepared = post_json(
        address,
        "/v1/prepare",
        Some("reader-token"),
        r#"{"sql":"items | where id == $1 | pick value"}"#,
    );
    assert_eq!(
        prepared.status,
        200,
        "{}",
        String::from_utf8_lossy(&prepared.body)
    );
    let body = prepared.json();
    let statement_id = body["statement_id"].as_u64().unwrap();
    assert_eq!(body["read_only"], true);
    assert_eq!(body["parameters"]["positional"], 1);
    assert_eq!(body["columns"][0]["name"], "value");

    let second = post_json(
        address,
        "/v1/execute",
        Some("reader-token"),
        &format!(r#"{{"statement_id":{statement_id},"parameters":[{{"U64":2}}]}}"#),
    );
    assert_eq!(second.status, 200);
    assert_eq!(second.json()["rows"], serde_json::json!([[20]]));
    let first = post_json(
        address,
        "/v1/execute",
        Some("reader-token"),
        &format!(r#"{{"statement_id":{statement_id},"parameters":[{{"U64":1}}]}}"#),
    );
    assert_eq!(first.status, 200);
    assert_eq!(first.json()["rows"], serde_json::json!([[10]]));

    let closed = delete(
        address,
        &format!("/v1/prepared/{statement_id}"),
        Some("reader-token"),
    );
    assert_eq!(closed.status, 200);
    assert_eq!(closed.json()["closed"], true);
    let missing = post_json(
        address,
        "/v1/execute",
        Some("reader-token"),
        &format!(r#"{{"statement_id":{statement_id},"parameters":[]}}"#),
    );
    assert_eq!(missing.status, 404);
    assert_eq!(missing.json()["error"]["code"], "statement_not_found");
    handle.shutdown();
}

#[test]
fn a_catalog_change_expires_a_prepared_plan() {
    let directory = TempDir::new().unwrap();
    let handle = start(
        directory.path(),
        configuration(vec![
            identity("reader-token", "reader", &["reader"]),
            identity("admin-token", "admin", &["admin"]),
        ]),
    );
    let address = address(&handle);
    let prepared = post_json(
        address,
        "/v1/prepare",
        Some("reader-token"),
        r#"{"sql":"items | count"}"#,
    );
    assert_eq!(prepared.status, 200);
    let statement_id = prepared.json()["statement_id"].as_u64().unwrap();
    let changed = post_query(
        address,
        Some("admin-token"),
        r#"{"sql":"create collection extra { id: u64 primary }"}"#,
    );
    assert_eq!(
        changed.status,
        200,
        "{}",
        String::from_utf8_lossy(&changed.body)
    );
    let expired = post_json(
        address,
        "/v1/execute",
        Some("reader-token"),
        &format!(r#"{{"statement_id":{statement_id},"parameters":[]}}"#),
    );
    assert_eq!(expired.status, 409);
    assert_eq!(expired.json()["error"]["code"], "statement_expired");
    let repaired = post_json(
        address,
        "/v1/prepare",
        Some("reader-token"),
        r#"{"sql":"items | count"}"#,
    );
    assert_eq!(repaired.status, 200);
    handle.shutdown();
}

#[test]
fn another_owner_cannot_use_a_prepared_statement() {
    let directory = TempDir::new().unwrap();
    let handle = start(
        directory.path(),
        configuration(vec![
            identity("alice-token", "alice", &["reader"]),
            identity("bob-token", "bob", &["reader"]),
        ]),
    );
    let address = address(&handle);
    let prepared = post_json(
        address,
        "/v1/prepare",
        Some("alice-token"),
        r#"{"sql":"items | count"}"#,
    );
    assert_eq!(prepared.status, 200);
    let statement_id = prepared.json()["statement_id"].as_u64().unwrap();
    let stolen = post_json(
        address,
        "/v1/execute",
        Some("bob-token"),
        &format!(r#"{{"statement_id":{statement_id},"parameters":[]}}"#),
    );
    assert_eq!(stolen.status, 404);
    let closed = delete(
        address,
        &format!("/v1/prepared/{statement_id}"),
        Some("bob-token"),
    );
    assert_eq!(closed.status, 404);
    let own = post_json(
        address,
        "/v1/execute",
        Some("alice-token"),
        &format!(r#"{{"statement_id":{statement_id},"parameters":[]}}"#),
    );
    assert_eq!(own.status, 200);
    handle.shutdown();
}

#[test]
fn a_prepared_write_is_executed() {
    let directory = TempDir::new().unwrap();
    let handle = start(
        directory.path(),
        configuration(vec![identity("writer-token", "writer", &["writer"])]),
    );
    let address = address(&handle);
    let prepared = post_json(
        address,
        "/v1/prepare",
        Some("writer-token"),
        r#"{"sql":"items | insert { id: 3, value: 30 }"}"#,
    );
    assert_eq!(
        prepared.status,
        200,
        "{}",
        String::from_utf8_lossy(&prepared.body)
    );
    let body = prepared.json();
    assert_eq!(body["read_only"], false);
    let statement_id = body["statement_id"].as_u64().unwrap();
    let executed = post_json(
        address,
        "/v1/execute",
        Some("writer-token"),
        &format!(r#"{{"statement_id":{statement_id},"parameters":[]}}"#),
    );
    assert_eq!(executed.status, 200);
    assert_eq!(executed.json()["affected"], 1);
    let counted = post_query(address, Some("writer-token"), r#"{"sql":"items | count"}"#);
    assert_eq!(counted.json()["rows"], serde_json::json!([[3]]));
    handle.shutdown();
}

#[test]
fn search_endpoint_ranks_multi_collection_and_enforces_rbac() {
    let directory = TempDir::new().unwrap();
    let db = Arc::new(Database::open(&engine(directory.path())).unwrap());
    db.execute(
        "create collection articles { id: u64 primary, owner: string(40), title: string(120), body: text, index ft on (title, body) using fulltext }",
    )
    .unwrap();
    db.execute(
        "create collection secrets { id: u64 primary, note: text, index ft_s on note using fulltext }",
    )
    .unwrap();
    db.execute("create role search_reader { grant select on collection(articles) }")
        .unwrap();
    db.execute("policy alice_only on articles { filter: session.user == row.owner }")
        .unwrap();
    db.execute(
        r#"articles | insert [
            { id: 1, owner: "alice", title: "Café Storage Engine", body: "Overview note" },
            { id: 2, owner: "alice", title: "Other", body: "Distributed engine running queries" },
            { id: 3, owner: "bob", title: "Engine secret", body: "Hidden from alice" }
        ]"#,
    )
    .unwrap();
    db.execute(r#"secrets | insert { id: 10, note: "engine internal" }"#)
        .unwrap();

    let handle = Server::start(
        db,
        engine(directory.path()),
        configuration(vec![identity("alice-token", "alice", &["search_reader"])]),
    )
    .unwrap();
    let addr = address(&handle);

    // Unauthenticated rejected
    assert_eq!(
        post_json(addr, "/v1/search", None, r#"{"query":"engine"}"#).status,
        401
    );

    // Invalid inputs fail closed with 400
    assert_eq!(
        post_json(
            addr,
            "/v1/search",
            Some("alice-token"),
            r#"{"query":"engine","take":5000}"#,
        )
        .status,
        400
    );
    assert_eq!(
        post_json(
            addr,
            "/v1/search",
            Some("alice-token"),
            r#"{"query":"engine","collections":["bad;drop"]}"#,
        )
        .status,
        400
    );

    // Explicit forbidden collection -> 403 PermissionDenied
    assert_eq!(
        post_json(
            addr,
            "/v1/search",
            Some("alice-token"),
            r#"{"query":"engine","collections":["secrets"]}"#,
        )
        .status,
        403
    );

    // Boosted search over permitted collection only sees alice's RLS rows
    let ok = post_json(
        addr,
        "/v1/search",
        Some("alice-token"),
        r#"{"query":"engine","boost":{"title":5.0,"body":1.0},"take":10}"#,
    );
    assert_eq!(ok.status, 200, "{}", String::from_utf8_lossy(&ok.body));
    let payload = ok.json();
    assert_eq!(payload["total"], 2);
    let hits = payload["hits"].as_array().unwrap();
    assert_eq!(hits[0]["collection"], "articles");
    assert_eq!(hits[0]["id"], "1");
    assert_eq!(hits[0]["field"], "title");
    assert!(hits[0]["snippet"].as_str().unwrap().contains("<em>Engine</em>"));
    assert_eq!(hits[0]["document"]["owner"], "alice");
    assert_eq!(hits[1]["id"], "2");

    // Partial edge-prefix ("stor" -> Storage) and infix substring ("ribut" -> Distributed)
    let partial_prefix = post_json(
        addr,
        "/v1/search",
        Some("alice-token"),
        r#"{"query":"stor","boost":{"title":5.0,"body":1.0},"take":10}"#,
    );
    assert_eq!(partial_prefix.status, 200);
    let p_hits = partial_prefix.json()["hits"].as_array().unwrap().clone();
    assert_eq!(p_hits.len(), 1);
    assert_eq!(p_hits[0]["id"], "1");
    assert!(p_hits[0]["snippet"].as_str().unwrap().contains("<em>Stor</em>age"));

    let partial_infix = post_json(
        addr,
        "/v1/search",
        Some("alice-token"),
        r#"{"query":"ribut","take":10}"#,
    );
    assert_eq!(partial_infix.status, 200);
    let i_hits = partial_infix.json()["hits"].as_array().unwrap().clone();
    assert_eq!(i_hits.len(), 1);
    assert_eq!(i_hits[0]["id"], "2");
    assert!(i_hits[0]["snippet"].as_str().unwrap().contains("Dist<em>ribut</em>ed"));

    handle.shutdown();
}
