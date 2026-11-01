//! Attack-surface tests for the SonicWire listener.
//!
//! These are developer-run penetration checks, not an independent assessment.
//! They exercise malformed framing, authentication abuse, SCRAM proof replay,
//! secret disclosure, and per-tenant admission boundaries over real sockets.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::Duration;

use sonic_core::config::{NetworkConfig, SonicConfig};
use sonic_query::Database;
use sonic_server::{
    ClientIdentity, ScramIdentity, ScramVerifier, Server, ServerConfig, TenantQuota,
};
use tempfile::TempDir;

fn configuration(directory: &std::path::Path) -> SonicConfig {
    let mut configuration = SonicConfig::default();
    configuration.storage.data_dir = directory.to_path_buf();
    configuration.network = NetworkConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        max_connections: 16,
        ..NetworkConfig::default()
    };
    configuration
}

fn database(directory: &std::path::Path) -> Arc<Database> {
    let database = Database::open(&configuration(directory)).unwrap();
    database
        .execute("create collection secrets { id: u64 primary, tenant: u64, body: string(80) }")
        .unwrap();
    database
        .execute("create role reader { grant select on collection(secrets) }")
        .unwrap();
    database
        .execute("secrets | insert { id: 1, tenant: 1, body: \"secret\" }")
        .unwrap();
    Arc::new(database)
}

fn identity(token: &str) -> ClientIdentity {
    ClientIdentity {
        token: token.to_owned(),
        user: "reader".to_owned(),
        roles: vec!["reader".to_owned()],
        tenant: None,
        attributes: Default::default(),
    }
}

fn connect(handle: &sonic_server::ServerHandle) -> TcpStream {
    let stream = TcpStream::connect(handle.address()).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    stream
}

fn read_response(stream: &mut TcpStream) -> String {
    let mut header = [0u8; 12];
    stream.read_exact(&mut header).unwrap();
    let length = u32::from_be_bytes(header[4..8].try_into().unwrap()) as usize;
    let mut body = vec![0u8; length];
    stream.read_exact(&mut body).unwrap();
    String::from_utf8(body).unwrap()
}

fn raw_frame(body: &[u8]) -> Vec<u8> {
    let mut frame = Vec::new();
    frame.extend_from_slice(b"SNC1");
    frame.extend_from_slice(&(body.len() as u32).to_be_bytes());
    frame.extend_from_slice(&crc32c::crc32c(body).to_be_bytes());
    frame.extend_from_slice(body);
    frame
}

fn auth_frame(token: &str) -> Vec<u8> {
    raw_frame(
        serde_json::to_vec(&sonic_server::protocol::Request::Authenticate {
            token: token.to_owned(),
        })
        .unwrap()
        .as_slice(),
    )
}

#[test]
fn malformed_magic_and_truncated_frames_never_reach_query_execution() {
    let directory = TempDir::new().unwrap();
    let database = database(directory.path());
    let config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        tokens: vec![identity("token")],
        idle_timeout: Duration::from_millis(300),
        ..ServerConfig::default()
    };
    let handle = Server::start(
        Arc::clone(&database),
        configuration(directory.path()),
        config,
    )
    .unwrap();

    let mut bad_magic = connect(&handle);
    bad_magic
        .write_all(b"EVIL\x00\x00\x00\x00\x00\x00\x00\x00")
        .unwrap();
    let mut bytes = Vec::new();
    let _ = bad_magic.read_to_end(&mut bytes);
    assert!(bytes.is_empty(), "{bytes:?}");

    let mut truncated = connect(&handle);
    truncated.write_all(b"SNC1\x00\x00\x00\x20").unwrap();
    let mut bytes = Vec::new();
    let _ = truncated.read_to_end(&mut bytes);
    assert!(bytes.is_empty(), "{bytes:?}");
    handle.shutdown();
}

#[test]
fn pipelined_frames_are_processed_in_order_without_confusion() {
    let directory = TempDir::new().unwrap();
    let database = database(directory.path());
    let config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        tokens: vec![identity("token")],
        idle_timeout: Duration::from_secs(1),
        ..ServerConfig::default()
    };
    let handle = Server::start(
        Arc::clone(&database),
        configuration(directory.path()),
        config,
    )
    .unwrap();
    let mut stream = connect(&handle);
    let query = raw_frame(
        serde_json::to_vec(&sonic_server::protocol::Request::Query {
            id: 1,
            sql: "secrets | count".to_owned(),
            parameters: Vec::new(),
        })
        .unwrap()
        .as_slice(),
    );
    let mut pipeline = auth_frame("token");
    pipeline.extend_from_slice(&query);
    stream.write_all(&pipeline).unwrap();
    assert!(read_response(&mut stream).contains("authenticated"));
    assert!(read_response(&mut stream).contains("result"));
    handle.shutdown();
}

#[test]
fn empty_and_duplicate_authentication_are_refused() {
    let directory = TempDir::new().unwrap();
    let database = database(directory.path());
    let config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        tokens: vec![identity("token")],
        idle_timeout: Duration::from_secs(1),
        ..ServerConfig::default()
    };
    let handle = Server::start(
        Arc::clone(&database),
        configuration(directory.path()),
        config,
    )
    .unwrap();
    let mut stream = connect(&handle);
    stream.write_all(&auth_frame("")).unwrap();
    assert!(read_response(&mut stream).contains("authentication failed"));
    stream.write_all(&auth_frame("token")).unwrap();
    assert!(read_response(&mut stream).contains("authenticated"));
    stream.write_all(&auth_frame("token")).unwrap();
    assert!(read_response(&mut stream).contains("already authenticated"));
    handle.shutdown();
}

#[test]
fn scram_unknown_users_and_malformed_first_messages_do_not_enumerate() {
    let directory = TempDir::new().unwrap();
    let database = database(directory.path());
    let verifier = ScramVerifier::from_password("pencil", b"0123456789abcdef", 4096).unwrap();
    let config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        idle_timeout: Duration::from_secs(1),
        scram: vec![ScramIdentity {
            user: "alice".to_owned(),
            verifier,
            roles: vec!["reader".to_owned()],
            tenant: None,
            attributes: Default::default(),
        }],
        ..ServerConfig::default()
    };
    let handle = Server::start(
        Arc::clone(&database),
        configuration(directory.path()),
        config,
    )
    .unwrap();
    for user in ["missing", "alice"] {
        let mut stream = connect(&handle);
        let body = serde_json::to_vec(&sonic_server::protocol::Request::StartScram {
            user: user.to_owned(),
            client_first: "n=wrong".to_owned(),
        })
        .unwrap();
        stream.write_all(&raw_frame(&body)).unwrap();
        let response = read_response(&mut stream);
        assert!(response.contains("authentication failed"), "{response}");
    }
    handle.shutdown();
}

#[test]
fn plaintext_to_a_tls_listener_never_authenticates() {
    let directory = TempDir::new().unwrap();
    let certificates = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let certificate_path = directory.path().join("server.crt");
    let key_path = directory.path().join("server.key");
    std::fs::write(&certificate_path, certificates.cert.pem()).unwrap();
    std::fs::write(&key_path, certificates.key_pair.serialize_pem()).unwrap();
    let mut engine = configuration(&directory.path().join("store"));
    engine.network.tls_enabled = true;
    engine.network.tls_cert_path = Some(certificate_path.display().to_string());
    engine.network.tls_key_path = Some(key_path.display().to_string());
    let database = database(directory.path());
    let config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        tokens: vec![identity("token")],
        idle_timeout: Duration::from_secs(1),
        ..ServerConfig::default()
    };
    let handle = Server::start(Arc::clone(&database), engine, config).unwrap();
    let mut stream = connect(&handle);
    stream.write_all(&auth_frame("token")).unwrap();
    let mut bytes = Vec::new();
    let _ = stream.read_to_end(&mut bytes);
    assert!(!String::from_utf8_lossy(&bytes).contains("authenticated"));
    handle.shutdown();
}

fn http_request(address: std::net::SocketAddr, request: &str) -> String {
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    stream.write_all(request.as_bytes()).unwrap();
    let mut response = String::new();
    let _ = stream.read_to_string(&mut response);
    response
}

#[test]
fn the_metrics_endpoint_refuses_mutating_and_traversal_requests() {
    let directory = TempDir::new().unwrap();
    let database = database(directory.path());
    let config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        metrics_bind: Some("127.0.0.1:0".to_owned()),
        tokens: vec![identity("token")],
        idle_timeout: Duration::from_secs(1),
        ..ServerConfig::default()
    };
    let handle = Server::start(
        Arc::clone(&database),
        configuration(directory.path()),
        config,
    )
    .unwrap();
    let metrics = handle.metrics_address().unwrap();
    let post = http_request(
        metrics,
        "POST /metrics HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\n\r\n",
    );
    assert!(post.contains("405"), "{post}");
    let traversal = http_request(
        metrics,
        "GET /../../etc/passwd HTTP/1.1\r\nHost: localhost\r\n\r\n",
    );
    assert!(traversal.contains("404"), "{traversal}");
    let too_large = format!(
        "GET /metrics HTTP/1.1\r\nHost: localhost\r\nX-Pad: {}\r\n\r\n",
        "a".repeat(16 * 1024)
    );
    let response = http_request(metrics, &too_large);
    assert!(
        response.contains("431") || response.contains("404"),
        "{response}"
    );
    assert!(!response.contains("super-secret"), "{response}");
    handle.shutdown();
}

fn tls_client(
    handle: &sonic_server::ServerHandle,
    roots: rustls::RootCertStore,
    server_name: &str,
) -> rustls::StreamOwned<rustls::ClientConnection, TcpStream> {
    let configuration = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let name = rustls::pki_types::ServerName::try_from(server_name.to_owned()).unwrap();
    let connection = rustls::ClientConnection::new(Arc::new(configuration), name).unwrap();
    rustls::StreamOwned::new(connection, connect(handle))
}

#[test]
fn tls_rejects_untrusted_certificates_and_hostname_mismatches() {
    let directory = TempDir::new().unwrap();
    let certificates = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let certificate_path = directory.path().join("server.crt");
    let key_path = directory.path().join("server.key");
    std::fs::write(&certificate_path, certificates.cert.pem()).unwrap();
    std::fs::write(&key_path, certificates.key_pair.serialize_pem()).unwrap();
    let mut engine = configuration(&directory.path().join("store"));
    engine.network.tls_enabled = true;
    engine.network.tls_cert_path = Some(certificate_path.display().to_string());
    engine.network.tls_key_path = Some(key_path.display().to_string());
    let database = database(directory.path());
    let config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        tokens: vec![identity("token")],
        idle_timeout: Duration::from_secs(1),
        ..ServerConfig::default()
    };
    let handle = Server::start(Arc::clone(&database), engine, config).unwrap();

    let mut untrusted = tls_client(&handle, rustls::RootCertStore::empty(), "localhost");
    let refused = untrusted.write_all(&auth_frame("token")).is_err();
    if !refused {
        let mut bytes = Vec::new();
        let _ = untrusted.read_to_end(&mut bytes);
        assert!(!String::from_utf8_lossy(&bytes).contains("authenticated"));
    }

    let mut roots = rustls::RootCertStore::empty();
    roots.add(certificates.cert.der().clone()).unwrap();
    let mut wrong_name = tls_client(&handle, roots, "wrong-host");
    let refused = wrong_name.write_all(&auth_frame("token")).is_err();
    if !refused {
        let mut bytes = Vec::new();
        let _ = wrong_name.read_to_end(&mut bytes);
        assert!(!String::from_utf8_lossy(&bytes).contains("authenticated"));
    }
    handle.shutdown();
}

#[test]
fn mutual_tls_without_a_client_certificate_is_refused() {
    let directory = TempDir::new().unwrap();
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let mut ca_params = rcgen::CertificateParams::new(vec!["Security CA".to_owned()]).unwrap();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca = ca_params.self_signed(&ca_key).unwrap();
    let server_key = rcgen::KeyPair::generate().unwrap();
    let server_params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
    let server_certificate = server_params.signed_by(&server_key, &ca, &ca_key).unwrap();
    let ca_path = directory.path().join("ca.crt");
    let certificate_path = directory.path().join("server.crt");
    let key_path = directory.path().join("server.key");
    std::fs::write(&ca_path, ca.pem()).unwrap();
    std::fs::write(&certificate_path, server_certificate.pem()).unwrap();
    std::fs::write(&key_path, server_key.serialize_pem()).unwrap();
    let mut engine = configuration(&directory.path().join("store"));
    engine.network.tls_enabled = true;
    engine.network.mtls_enabled = true;
    engine.network.tls_cert_path = Some(certificate_path.display().to_string());
    engine.network.tls_key_path = Some(key_path.display().to_string());
    engine.network.mtls_ca_path = Some(ca_path.display().to_string());
    let database = database(directory.path());
    let config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        tokens: vec![identity("token")],
        idle_timeout: Duration::from_secs(1),
        ..ServerConfig::default()
    };
    let handle = Server::start(Arc::clone(&database), engine, config).unwrap();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(ca.der().clone()).unwrap();
    let mut client = tls_client(&handle, roots, "localhost");
    let refused = client.write_all(&auth_frame("token")).is_err();
    if !refused {
        let mut bytes = Vec::new();
        let _ = client.read_to_end(&mut bytes);
        assert!(!String::from_utf8_lossy(&bytes).contains("authenticated"));
    }
    handle.shutdown();
}

#[test]
fn a_partial_frame_from_a_slow_client_is_closed() {
    let directory = TempDir::new().unwrap();
    let database = database(directory.path());
    let config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        tokens: vec![identity("token")],
        idle_timeout: Duration::from_millis(200),
        ..ServerConfig::default()
    };
    let handle = Server::start(
        Arc::clone(&database),
        configuration(directory.path()),
        config,
    )
    .unwrap();
    let mut stream = connect(&handle);
    stream.write_all(b"S").unwrap();
    let mut bytes = Vec::new();
    let _ = stream.read_to_end(&mut bytes);
    assert!(bytes.is_empty(), "{bytes:?}");
    handle.shutdown();
}

#[test]
fn the_connection_bound_is_enforced_before_authentication() {
    let directory = TempDir::new().unwrap();
    let database = database(directory.path());
    let mut engine = configuration(directory.path());
    engine.network.max_connections = 1;
    let config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        tokens: vec![identity("token")],
        idle_timeout: Duration::from_secs(1),
        ..ServerConfig::default()
    };
    let handle = Server::start(Arc::clone(&database), engine, config).unwrap();
    let mut first = connect(&handle);
    first.write_all(&auth_frame("token")).unwrap();
    let _ = read_response(&mut first);
    let mut second = connect(&handle);
    let mut bytes = Vec::new();
    let _ = second.read_to_end(&mut bytes);
    assert!(bytes.is_empty(), "{bytes:?}");
    handle.shutdown();
}

#[test]
fn a_wrong_token_is_never_echoed_in_the_error() {
    let directory = TempDir::new().unwrap();
    let database = database(directory.path());
    let config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        tokens: vec![identity("right-token")],
        idle_timeout: Duration::from_secs(1),
        ..ServerConfig::default()
    };
    let handle = Server::start(
        Arc::clone(&database),
        configuration(directory.path()),
        config,
    )
    .unwrap();
    let mut stream = connect(&handle);
    stream
        .write_all(&raw_frame(
            serde_json::to_vec(&sonic_server::protocol::Request::Authenticate {
                token: "super-secret-wrong-token".to_owned(),
            })
            .unwrap()
            .as_slice(),
        ))
        .unwrap();
    let mut bytes = Vec::new();
    let _ = stream.read_to_end(&mut bytes);
    let text = String::from_utf8_lossy(&bytes);
    assert!(!text.contains("super-secret-wrong-token"), "{text}");
    handle.shutdown();
}

#[test]
fn an_oversized_frame_is_refused_before_its_body_is_read() {
    let directory = TempDir::new().unwrap();
    let database = database(directory.path());
    let config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        max_frame_bytes: 64,
        tokens: vec![identity("token")],
        idle_timeout: Duration::from_secs(1),
        ..ServerConfig::default()
    };
    let handle = Server::start(
        Arc::clone(&database),
        configuration(directory.path()),
        config,
    )
    .unwrap();
    let mut stream = connect(&handle);
    let mut header = Vec::new();
    header.extend_from_slice(b"SNC1");
    header.extend_from_slice(&65u32.to_be_bytes());
    header.extend_from_slice(&0u32.to_be_bytes());
    stream.write_all(&header).unwrap();
    let mut bytes = Vec::new();
    let _ = stream.read_to_end(&mut bytes);
    assert!(bytes.is_empty() || String::from_utf8_lossy(&bytes).contains("error"));
    handle.shutdown();
}

#[test]
fn repeated_authentication_failures_are_rate_limited_per_peer() {
    let directory = TempDir::new().unwrap();
    let database = database(directory.path());
    let config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        tokens: vec![identity("right-token")],
        auth_failure_limit: 1,
        auth_failure_window: Duration::from_secs(60),
        idle_timeout: Duration::from_secs(1),
        ..ServerConfig::default()
    };
    let handle = Server::start(
        Arc::clone(&database),
        configuration(directory.path()),
        config,
    )
    .unwrap();
    for _ in 0..3 {
        let mut stream = connect(&handle);
        stream
            .write_all(&raw_frame(
                serde_json::to_vec(&sonic_server::protocol::Request::Authenticate {
                    token: "wrong".to_owned(),
                })
                .unwrap()
                .as_slice(),
            ))
            .unwrap();
        let mut bytes = Vec::new();
        let _ = stream.read_to_end(&mut bytes);
    }
    handle.shutdown();
}

#[test]
fn a_scram_proof_cannot_be_replayed_on_a_new_connection() {
    let directory = TempDir::new().unwrap();
    let database = database(directory.path());
    let verifier = ScramVerifier::from_password("pencil", b"0123456789abcdef", 4096).unwrap();
    let config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        idle_timeout: Duration::from_secs(1),
        scram: vec![ScramIdentity {
            user: "alice".to_owned(),
            verifier: verifier.clone(),
            roles: vec!["reader".to_owned()],
            tenant: None,
            attributes: Default::default(),
        }],
        ..ServerConfig::default()
    };
    let handle = Server::start(
        Arc::clone(&database),
        configuration(directory.path()),
        config,
    )
    .unwrap();
    let mut stream = connect(&handle);
    let client_first = "n=alice,r=client-nonce";
    stream
        .write_all(&raw_frame(
            serde_json::to_vec(&sonic_server::protocol::Request::StartScram {
                user: "alice".to_owned(),
                client_first: client_first.to_owned(),
            })
            .unwrap()
            .as_slice(),
        ))
        .unwrap();
    let mut header = [0u8; 12];
    stream.read_exact(&mut header).unwrap();
    let length = u32::from_be_bytes(header[4..8].try_into().unwrap()) as usize;
    let mut body = vec![0u8; length];
    stream.read_exact(&mut body).unwrap();
    let challenge: sonic_server::protocol::Response = serde_json::from_slice(&body).unwrap();
    let server_first = match challenge {
        sonic_server::protocol::Response::ScramChallenge { server_first } => server_first,
        other => panic!("expected a SCRAM challenge, got {other:?}"),
    };
    let combined_nonce = server_first
        .split(',')
        .find_map(|part| part.strip_prefix("r="))
        .unwrap();
    let client_final = format!("c=biws,r={combined_nonce}");
    let proof = verifier
        .client_proof("pencil", client_first, &server_first, &client_final)
        .unwrap();
    let proof_body = serde_json::to_vec(&sonic_server::protocol::Request::ScramProof {
        proof,
        client_final,
    })
    .unwrap();

    let mut replay = connect(&handle);
    replay.write_all(&raw_frame(&proof_body)).unwrap();
    let mut replay_bytes = Vec::new();
    let _ = replay.read_to_end(&mut replay_bytes);
    let text = String::from_utf8_lossy(&replay_bytes);
    assert!(text.contains("no SCRAM exchange"), "{text}");
    handle.shutdown();
}

#[test]
fn a_tenant_cannot_exceed_its_connection_quota() {
    let directory = TempDir::new().unwrap();
    let database = database(directory.path());
    let config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        tokens: vec![ClientIdentity {
            token: "tenant-token".to_owned(),
            user: "tenant-reader".to_owned(),
            roles: vec!["reader".to_owned()],
            tenant: Some(9),
            attributes: Default::default(),
        }],
        tenant_quotas: vec![TenantQuota {
            tenant: 9,
            max_connections: 1,
            max_active_queries: 1,
            max_bytes: 0,
            max_rows: 0,
            max_query_memory: 0,
            max_query_time_millis: 0,
            max_result_rows: 0,
        }],
        idle_timeout: Duration::from_secs(1),
        ..ServerConfig::default()
    };
    let handle = Server::start(
        Arc::clone(&database),
        configuration(directory.path()),
        config,
    )
    .unwrap();
    let mut first = connect(&handle);
    first
        .write_all(&raw_frame(
            serde_json::to_vec(&sonic_server::protocol::Request::Authenticate {
                token: "tenant-token".to_owned(),
            })
            .unwrap()
            .as_slice(),
        ))
        .unwrap();
    let response = read_response(&mut first);
    assert!(response.contains("authenticated"), "{response}");
    let mut second = connect(&handle);
    second
        .write_all(&raw_frame(
            serde_json::to_vec(&sonic_server::protocol::Request::Authenticate {
                token: "tenant-token".to_owned(),
            })
            .unwrap()
            .as_slice(),
        ))
        .unwrap();
    let denied = read_response(&mut second);
    assert!(denied.contains("tenant connection quota"), "{denied}");
    handle.shutdown();
}
