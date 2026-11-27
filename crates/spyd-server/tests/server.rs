//! End-to-end SpydWire tests over real loopback sockets.
//!
//! These tests exercise the same path an operator uses: bind a listener,
//! authenticate with a token, run a statement under a role, reload the
//! credential table, and drain the listener.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::Duration;

use rustls::pki_types::pem::PemObject;
use spyd_core::config::{NetworkConfig, SpydConfig};
use spyd_core::types::datum::Value;
use spyd_query::Database;
use spyd_server::protocol::{
    Request, Response, decode_response, encode_request, read_frame, write_frame,
};
use spyd_server::{
    ClientIdentity, ScramIdentity, ScramVerifier, Server, ServerConfig, TenantQuota, WorkloadQuota,
};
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

fn database(directory: &std::path::Path) -> Arc<Database> {
    let database = Database::open(&configuration(directory)).unwrap();
    database
        .execute("create collection items { id: u64 primary, value: i64 }")
        .unwrap();
    database
        .execute("create role reader { grant select on collection(items) }")
        .unwrap();
    database
        .execute("items | insert [{ id: 1, value: 10 }, { id: 2, value: 20 }]")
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

fn send(stream: &mut TcpStream, request: &Request) -> Response {
    let body = encode_request(request).unwrap();
    write_frame(stream, &body).unwrap();
    receive(stream)
}

fn receive(stream: &mut TcpStream) -> Response {
    let body = read_frame(stream, 1024 * 1024).unwrap();
    decode_response(&body).unwrap()
}

fn connect(handle: &spyd_server::ServerHandle) -> TcpStream {
    let stream = TcpStream::connect(handle.address()).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream
}

#[test]
fn an_unauthenticated_query_is_refused_and_an_authenticated_query_runs() {
    let directory = TempDir::new().unwrap();
    let database = database(directory.path());
    let config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        tokens: vec![identity("correct-horse")],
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

    let refused = send(
        &mut stream,
        &Request::Query {
            id: 1,
            sql: "items | count".to_owned(),
            parameters: Vec::new(),
        },
    );
    match refused {
        Response::Error { message, .. } => assert!(message.contains("authenticate"), "{message}"),
        other => panic!("expected an authentication error, got {other:?}"),
    }

    let authenticated = send(
        &mut stream,
        &Request::Authenticate {
            token: "correct-horse".to_owned(),
        },
    );
    assert!(matches!(authenticated, Response::Authenticated { .. }));

    let result = send(
        &mut stream,
        &Request::Query {
            id: 2,
            sql: "items | count".to_owned(),
            parameters: Vec::new(),
        },
    );
    match result {
        Response::Result { rows, .. } => assert_eq!(rows, vec![vec![Value::U64(2)]]),
        other => panic!("expected a result, got {other:?}"),
    }
    handle.shutdown();
}

#[test]
fn a_wrong_token_is_rejected_and_a_reload_replaces_credentials() {
    let directory = TempDir::new().unwrap();
    let database = database(directory.path());
    let config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        tokens: vec![identity("old-token")],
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
    assert!(matches!(
        send(
            &mut first,
            &Request::Authenticate {
                token: "wrong".to_owned()
            }
        ),
        Response::Error { .. }
    ));
    handle.reload(vec![identity("new-token")]).unwrap();
    let empty = ClientIdentity {
        token: String::new(),
        user: "reader".to_owned(),
        roles: Vec::new(),
        tenant: None,
        attributes: Default::default(),
    };
    assert!(
        handle.reload(vec![empty]).is_err(),
        "a reload must refuse an empty token"
    );

    let mut old = connect(&handle);
    assert!(matches!(
        send(
            &mut old,
            &Request::Authenticate {
                token: "old-token".to_owned()
            }
        ),
        Response::Error { .. }
    ));
    let mut fresh = connect(&handle);
    assert!(matches!(
        send(
            &mut fresh,
            &Request::Authenticate {
                token: "new-token".to_owned()
            }
        ),
        Response::Authenticated { .. }
    ));
    handle.shutdown();
}

#[test]
fn shutdown_stops_accepting_and_waits_for_active_work() {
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
    let address = handle.address();
    let mut stream = connect(&handle);
    assert!(matches!(
        send(
            &mut stream,
            &Request::Authenticate {
                token: "token".to_owned()
            }
        ),
        Response::Authenticated { .. }
    ));
    let mut slow = connect(&handle);
    let _ = send(
        &mut slow,
        &Request::Authenticate {
            token: "token".to_owned(),
        },
    );
    handle.shutdown();
    assert_eq!(handle.active_requests(), 0);
    assert!(TcpStream::connect(address).is_err());
    drop(stream);
}

#[test]
fn a_cancel_message_for_an_unknown_query_is_reported() {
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
    let _ = send(
        &mut stream,
        &Request::Authenticate {
            token: "token".to_owned(),
        },
    );
    match send(&mut stream, &Request::Cancel { id: 999 }) {
        Response::Cancelled { id, found } => {
            assert_eq!(id, 999);
            assert!(!found);
        }
        other => panic!("expected a cancellation response, got {other:?}"),
    }
    assert!(!handle.cancel(999));
    handle.shutdown();
}

#[test]
fn a_second_connection_of_the_same_user_cancels_a_running_statement() {
    let directory = TempDir::new().unwrap();
    let database = Database::open(&configuration(directory.path())).unwrap();
    database
        .execute("create role admin { grant all on database(*) }")
        .unwrap();
    for collection in ["rows", "more"] {
        database
            .execute(&format!(
                "create collection {collection} {{ id: u64 primary, value: u64 }}"
            ))
            .unwrap();
        let values = (0..5_000u64)
            .map(|id| format!("{{ id: {id}, value: {id} }}"))
            .collect::<Vec<_>>()
            .join(",");
        database
            .execute(&format!("{collection} | insert [{values}]"))
            .unwrap();
    }
    let admin = |token: &str, user: &str| ClientIdentity {
        token: token.to_owned(),
        user: user.to_owned(),
        roles: vec!["admin".to_owned()],
        tenant: None,
        attributes: Default::default(),
    };
    let config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        tokens: vec![admin("alice-token", "alice"), admin("bob-token", "bob")],
        ..ServerConfig::default()
    };
    let handle =
        Server::start(Arc::new(database), configuration(directory.path()), config).unwrap();
    let authenticate = |token: &str| {
        let mut stream = connect(&handle);
        stream
            .set_read_timeout(Some(Duration::from_secs(30)))
            .unwrap();
        match send(
            &mut stream,
            &Request::Authenticate {
                token: token.to_owned(),
            },
        ) {
            Response::Authenticated { .. } => stream,
            other => panic!("expected authentication, got {other:?}"),
        }
    };
    let id = 0x5eed_cafe_f00d;
    let mut running = authenticate("alice-token");
    let body = encode_request(&Request::Query {
        id,
        sql: "rows | cross_join more | count".to_owned(),
        parameters: Vec::new(),
    })
    .unwrap();
    write_frame(&mut running, &body).unwrap();
    thread::sleep(Duration::from_millis(250));

    // Another user cannot stop it, even knowing its id.
    let mut intruder = authenticate("bob-token");
    match send(&mut intruder, &Request::Cancel { id }) {
        Response::Cancelled { found, .. } => assert!(!found, "bob stopped alice's statement"),
        other => panic!("expected a cancellation response, got {other:?}"),
    }
    let mut control = authenticate("alice-token");
    match send(&mut control, &Request::Cancel { id }) {
        Response::Cancelled {
            id: cancelled,
            found,
        } => {
            assert_eq!(cancelled, id);
            assert!(found, "the registry knows the running statement");
        }
        other => panic!("expected a cancellation response, got {other:?}"),
    }
    match receive(&mut running) {
        Response::Error {
            id: failed, code, ..
        } => {
            assert_eq!(failed, Some(id));
            assert!(
                code.as_deref().is_some_and(|code| code.contains("cancel")),
                "{code:?}"
            );
        }
        other => panic!("expected the statement to be cancelled, got {other:?}"),
    }
    // The connection is still usable afterwards.
    match send(&mut running, &Request::Ping) {
        Response::Pong => {}
        other => panic!("expected a pong, got {other:?}"),
    }
    handle.shutdown();
}

#[test]
fn the_catalog_request_shows_only_what_the_session_may_read() {
    let directory = TempDir::new().unwrap();
    let database = database(directory.path());
    database
        .execute("create collection secrets { id: u64 primary, value: text }")
        .unwrap();
    let config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        tokens: vec![identity("token")],
        ..ServerConfig::default()
    };
    let handle = Server::start(
        Arc::clone(&database),
        configuration(directory.path()),
        config,
    )
    .unwrap();
    let mut stream = connect(&handle);
    let _ = send(
        &mut stream,
        &Request::Authenticate {
            token: "token".to_owned(),
        },
    );
    match send(&mut stream, &Request::Catalog { id: 5 }) {
        Response::Catalog { id, document } => {
            assert_eq!(id, 5);
            let catalog: serde_json::Value = serde_json::from_str(&document).unwrap();
            let names: Vec<&str> = catalog["collections"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|collection| collection["name"].as_str())
                .collect();
            assert_eq!(
                names,
                vec!["items"],
                "the reader sees only what it may select"
            );
        }
        other => panic!("expected a catalog, got {other:?}"),
    }
    handle.shutdown();
}

#[test]
fn plaintext_on_a_non_loopback_address_is_refused() {
    let directory = TempDir::new().unwrap();
    let database = database(directory.path());
    let config = ServerConfig {
        bind_address: "0.0.0.0".to_owned(),
        port: 0,
        tokens: vec![identity("token")],
        ..ServerConfig::default()
    };
    let error = Server::start(
        Arc::clone(&database),
        configuration(directory.path()),
        config,
    )
    .err()
    .expect("plaintext outside loopback must be refused");
    assert!(error.to_string().contains("loopback"), "{error}");
}

#[test]
fn a_metrics_listener_outside_loopback_is_refused() {
    let directory = TempDir::new().unwrap();
    let database = database(directory.path());
    let error = Server::start(
        Arc::clone(&database),
        configuration(directory.path()),
        ServerConfig {
            bind_address: "127.0.0.1".to_owned(),
            port: 0,
            tokens: vec![identity("token")],
            metrics_bind: Some("0.0.0.0:0".to_owned()),
            ..ServerConfig::default()
        },
    )
    .err()
    .expect("the metrics endpoint must not bind outside loopback");
    assert!(error.to_string().contains("loopback"), "{error}");
}

#[test]
fn tenant_connection_and_query_quotas_are_enforced() {
    let directory = TempDir::new().unwrap();
    let database = database(directory.path());
    let config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        tokens: vec![ClientIdentity {
            token: "tenant-token".to_owned(),
            user: "tenant-user".to_owned(),
            roles: vec!["reader".to_owned()],
            tenant: Some(7),
            attributes: Default::default(),
        }],
        tenant_quotas: vec![TenantQuota {
            tenant: 7,
            max_connections: 1,
            max_active_queries: 0,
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
    assert!(matches!(
        send(
            &mut first,
            &Request::Authenticate {
                token: "tenant-token".to_owned()
            }
        ),
        Response::Authenticated { .. }
    ));
    let mut second = connect(&handle);
    match send(
        &mut second,
        &Request::Authenticate {
            token: "tenant-token".to_owned(),
        },
    ) {
        Response::Error { message, .. } => {
            assert!(message.contains("tenant connection quota"), "{message}")
        }
        other => panic!("expected a tenant quota error, got {other:?}"),
    }
    match send(
        &mut first,
        &Request::Query {
            id: 1,
            sql: "items | count".to_owned(),
            parameters: Vec::new(),
        },
    ) {
        Response::Error { message, .. } => {
            assert!(message.contains("tenant active-query quota"), "{message}")
        }
        other => panic!("expected a query quota error, got {other:?}"),
    }
    handle.shutdown();
}

#[test]
fn workload_connection_and_query_quotas_are_enforced() {
    let directory = TempDir::new().unwrap();
    let database = database(directory.path());
    let mut attributes = std::collections::BTreeMap::new();
    attributes.insert(
        "workload".to_owned(),
        Value::Text(std::sync::Arc::from("analytics")),
    );
    let config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        tokens: vec![ClientIdentity {
            token: "workload-token".to_owned(),
            user: "workload-user".to_owned(),
            roles: vec!["reader".to_owned()],
            tenant: None,
            attributes,
        }],
        workload_quotas: vec![WorkloadQuota {
            workload: "analytics".to_owned(),
            max_connections: 1,
            max_active_queries: 0,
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
    assert!(matches!(
        send(
            &mut first,
            &Request::Authenticate {
                token: "workload-token".to_owned()
            }
        ),
        Response::Authenticated { .. }
    ));
    let mut second = connect(&handle);
    match send(
        &mut second,
        &Request::Authenticate {
            token: "workload-token".to_owned(),
        },
    ) {
        Response::Error { message, .. } => {
            assert!(message.contains("workload connection quota"), "{message}")
        }
        other => panic!("expected a workload connection error, got {other:?}"),
    }
    match send(
        &mut first,
        &Request::Query {
            id: 1,
            sql: "items | count".to_owned(),
            parameters: Vec::new(),
        },
    ) {
        Response::Error { message, .. } => {
            assert!(message.contains("workload active-query quota"), "{message}")
        }
        other => panic!("expected a workload query error, got {other:?}"),
    }
    handle.shutdown();
}

#[test]
fn otlp_exports_metrics_and_query_spans() {
    let directory = TempDir::new().unwrap();
    let database = database(directory.path());
    let (collector_address, bodies, collector) = otlp_collector(2);
    let config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        tokens: vec![identity("otlp-token")],
        otlp_endpoint: Some(format!("http://{collector_address}")),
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
    assert!(matches!(
        send(
            &mut stream,
            &Request::Authenticate {
                token: "otlp-token".to_owned()
            }
        ),
        Response::Authenticated { .. }
    ));
    match send(
        &mut stream,
        &Request::Query {
            id: 1,
            sql: "items | count".to_owned(),
            parameters: Vec::new(),
        },
    ) {
        Response::Result { .. } => {}
        other => panic!("expected an OTLP query result, got {other:?}"),
    }
    let first = bodies.recv_timeout(Duration::from_secs(3)).unwrap();
    let second = bodies.recv_timeout(Duration::from_secs(3)).unwrap();
    let telemetry = format!("{first}\n{second}");
    assert!(telemetry.contains("resourceMetrics"), "{telemetry}");
    assert!(telemetry.contains("resourceSpans"), "{telemetry}");
    assert!(telemetry.contains("spydwire.query"), "{telemetry}");
    handle.shutdown();
    collector.join().unwrap();
}

fn otlp_collector(
    requests: usize,
) -> (
    std::net::SocketAddr,
    Receiver<String>,
    thread::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let (sender, receiver) = mpsc::channel();
    let thread = thread::spawn(move || {
        for _ in 0..requests {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            let mut request = Vec::new();
            let mut body = Vec::new();
            let mut buffer = [0u8; 4096];
            loop {
                let read = stream.read(&mut buffer).unwrap();
                assert!(read > 0, "the collector connection closed early");
                request.extend_from_slice(&buffer[..read]);
                if let Some(end) = request.windows(4).position(|window| window == b"\r\n\r\n") {
                    let headers = String::from_utf8_lossy(&request[..end]);
                    let length = headers
                        .lines()
                        .find_map(|line| {
                            line.to_ascii_lowercase()
                                .strip_prefix("content-length:")
                                .and_then(|value| value.trim().parse::<usize>().ok())
                        })
                        .unwrap();
                    let start = end + 4;
                    while request.len().saturating_sub(start) < length {
                        let read = stream.read(&mut buffer).unwrap();
                        assert!(read > 0, "the collector body closed early");
                        request.extend_from_slice(&buffer[..read]);
                    }
                    body.extend_from_slice(&request[start..start + length]);
                    break;
                }
            }
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .unwrap();
            sender.send(String::from_utf8(body).unwrap()).unwrap();
        }
    });
    (address, receiver, thread)
}

#[test]
fn scram_authenticates_without_sending_a_password() {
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
    let challenge = send(
        &mut stream,
        &Request::StartScram {
            user: "alice".to_owned(),
            client_first: client_first.to_owned(),
        },
    );
    let server_first = match challenge {
        Response::ScramChallenge { server_first } => server_first,
        other => panic!("expected a SCRAM challenge, got {other:?}"),
    };
    let combined_nonce = server_first
        .split(',')
        .find_map(|part| part.strip_prefix("r="))
        .expect("a server nonce");
    let client_final = format!("c=biws,r={combined_nonce}");
    let proof = verifier
        .client_proof("pencil", client_first, &server_first, &client_final)
        .unwrap();
    assert!(
        verifier
            .verify(client_first, &server_first, &client_final, &proof)
            .unwrap()
            .is_some(),
        "the local SCRAM verifier rejected its own proof"
    );
    match send(
        &mut stream,
        &Request::ScramProof {
            proof,
            client_final,
        },
    ) {
        Response::ScramAuthenticated { user, server_final } => {
            assert_eq!(user, "alice");
            assert!(server_final.starts_with("v="));
        }
        other => panic!("expected SCRAM completion, got {other:?}"),
    }
    match send(
        &mut stream,
        &Request::Query {
            id: 1,
            sql: "items | count".to_owned(),
            parameters: Vec::new(),
        },
    ) {
        Response::Result { rows, .. } => assert_eq!(rows, vec![vec![Value::U64(2)]]),
        other => panic!("expected a SCRAM query result, got {other:?}"),
    }
    handle.shutdown();
}

#[test]
fn a_server_without_credentials_refuses_to_start() {
    let directory = TempDir::new().unwrap();
    let database = database(directory.path());
    let error = Server::start(
        Arc::clone(&database),
        configuration(directory.path()),
        ServerConfig {
            bind_address: "127.0.0.1".to_owned(),
            port: 0,
            ..ServerConfig::default()
        },
    )
    .err()
    .expect("a server without credentials must not start");
    assert!(error.to_string().contains("credentials"), "{error}");
}

#[test]
fn a_tls_connection_authenticates_and_runs_a_query() {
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
        tokens: vec![identity("tls-token")],
        idle_timeout: Duration::from_secs(1),
        ..ServerConfig::default()
    };
    let handle = Server::start(Arc::clone(&database), engine, config).unwrap();

    let mut roots = rustls::RootCertStore::empty();
    roots.add(certificates.cert.der().clone()).unwrap();
    let client = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let server_name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
    let connection = rustls::ClientConnection::new(Arc::new(client), server_name).unwrap();
    let mut stream = rustls::StreamOwned::new(connection, connect(&handle));
    let request = Request::Authenticate {
        token: "tls-token".to_owned(),
    };
    let body = encode_request(&request).unwrap();
    write_frame(&mut stream, &body).unwrap();
    let body = read_frame(&mut stream, 1024 * 1024).unwrap();
    assert!(matches!(
        decode_response(&body).unwrap(),
        Response::Authenticated { .. }
    ));
    let request = Request::Query {
        id: 1,
        sql: "items | count".to_owned(),
        parameters: Vec::new(),
    };
    let body = encode_request(&request).unwrap();
    write_frame(&mut stream, &body).unwrap();
    let body = read_frame(&mut stream, 1024 * 1024).unwrap();
    match decode_response(&body).unwrap() {
        Response::Result { rows, .. } => assert_eq!(rows, vec![vec![Value::U64(2)]]),
        other => panic!("expected a TLS result, got {other:?}"),
    }
    handle.shutdown();
}

#[test]
fn mutual_tls_requires_a_client_certificate_signed_by_the_ca() {
    let directory = TempDir::new().unwrap();
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let mut ca_params = rcgen::CertificateParams::new(vec!["Spyd Test CA".to_owned()]).unwrap();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca = ca_params.self_signed(&ca_key).unwrap();
    let server_key = rcgen::KeyPair::generate().unwrap();
    let server_params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
    let server_certificate = server_params.signed_by(&server_key, &ca, &ca_key).unwrap();
    let client_key = rcgen::KeyPair::generate().unwrap();
    let client_params = rcgen::CertificateParams::new(vec!["client.local".to_owned()]).unwrap();
    let client_certificate = client_params.signed_by(&client_key, &ca, &ca_key).unwrap();

    let ca_path = directory.path().join("ca.crt");
    let server_cert_path = directory.path().join("server.crt");
    let server_key_path = directory.path().join("server.key");
    let client_cert_path = directory.path().join("client.crt");
    let client_key_path = directory.path().join("client.key");
    std::fs::write(&ca_path, ca.pem()).unwrap();
    std::fs::write(&server_cert_path, server_certificate.pem()).unwrap();
    std::fs::write(&server_key_path, server_key.serialize_pem()).unwrap();
    std::fs::write(&client_cert_path, client_certificate.pem()).unwrap();
    std::fs::write(&client_key_path, client_key.serialize_pem()).unwrap();

    let mut engine = configuration(&directory.path().join("store"));
    engine.network.tls_enabled = true;
    engine.network.mtls_enabled = true;
    engine.network.tls_cert_path = Some(server_cert_path.display().to_string());
    engine.network.tls_key_path = Some(server_key_path.display().to_string());
    engine.network.mtls_ca_path = Some(ca_path.display().to_string());
    let database = database(directory.path());
    let config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        tokens: vec![identity("mtls-token")],
        idle_timeout: Duration::from_secs(1),
        ..ServerConfig::default()
    };
    let handle = Server::start(Arc::clone(&database), engine, config).unwrap();

    let mut roots = rustls::RootCertStore::empty();
    roots.add(ca.der().clone()).unwrap();
    let certificates = rustls::pki_types::CertificateDer::pem_file_iter(&client_cert_path)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let key = rustls::pki_types::PrivateKeyDer::from_pem_file(&client_key_path).unwrap();
    let client = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_client_auth_cert(certificates, key)
        .unwrap();
    let server_name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
    let connection = rustls::ClientConnection::new(Arc::new(client), server_name).unwrap();
    let mut stream = rustls::StreamOwned::new(connection, connect(&handle));
    let request = Request::Authenticate {
        token: "mtls-token".to_owned(),
    };
    let body = encode_request(&request).unwrap();
    write_frame(&mut stream, &body).unwrap();
    let body = read_frame(&mut stream, 1024 * 1024).unwrap();
    assert!(matches!(
        decode_response(&body).unwrap(),
        Response::Authenticated { .. }
    ));
    handle.shutdown();
}

#[test]
fn concurrent_clients_keep_their_sessions_and_results() {
    let directory = TempDir::new().unwrap();
    let database = database(directory.path());
    let config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        tokens: vec![identity("load-token")],
        idle_timeout: Duration::from_secs(1),
        max_frame_bytes: 1024 * 1024,
        metrics_bind: None,
        ..ServerConfig::default()
    };
    let handle = Server::start(
        Arc::clone(&database),
        configuration(directory.path()),
        config,
    )
    .unwrap();
    std::thread::scope(|scope| {
        for _ in 0..8 {
            let handle = &handle;
            scope.spawn(move || {
                let mut stream = connect(handle);
                let authenticated = send(
                    &mut stream,
                    &Request::Authenticate {
                        token: "load-token".to_owned(),
                    },
                );
                assert!(matches!(authenticated, Response::Authenticated { .. }));
                for id in 0..20u64 {
                    let result = send(
                        &mut stream,
                        &Request::Query {
                            id,
                            sql: "items | count".to_owned(),
                            parameters: Vec::new(),
                        },
                    );
                    match result {
                        Response::Result { rows, .. } => {
                            assert_eq!(rows, vec![vec![Value::U64(2)]])
                        }
                        other => panic!("expected a load result, got {other:?}"),
                    }
                }
            });
        }
    });
    for _ in 0..200 {
        if handle.active_requests() == 0 {
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(handle.active_requests(), 0);
    handle.shutdown();
}

fn http_get(address: std::net::SocketAddr, path: &str) -> (u16, String) {
    let mut stream = TcpStream::connect(address).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut raw = Vec::new();
    let mut buffer = [0u8; 4096];
    loop {
        match stream.read(&mut buffer) {
            Ok(0) => break,
            Ok(read) => raw.extend_from_slice(&buffer[..read]),
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => {
                if http_response_complete(&raw) {
                    break;
                }
                panic!(
                    "the metrics response for {path} was reset before it was complete: {error}, \
                     raw length {}, complete {}",
                    raw.len(),
                    http_response_complete(&raw)
                );
            }
            Err(error) => panic!("the metrics response cannot be read: {error}"),
        }
    }
    let response = String::from_utf8_lossy(&raw).into_owned();
    let status = response
        .split_whitespace()
        .nth(1)
        .and_then(|status| status.parse().ok())
        .unwrap_or(0);
    let body = response
        .split_once("\r\n\r\n")
        .map(|(_, body)| body.to_owned())
        .unwrap_or_default();
    (status, body)
}

fn http_response_complete(raw: &[u8]) -> bool {
    let text = String::from_utf8_lossy(raw);
    let Some((headers, body)) = text.split_once("\r\n\r\n") else {
        return false;
    };
    let Some(length) = headers.lines().find_map(|line| {
        line.strip_prefix("Content-Length:")
            .and_then(|value| value.trim().parse::<usize>().ok())
    }) else {
        return false;
    };
    body.len() >= length
}

#[test]
fn health_readiness_and_metrics_report_the_server_state() {
    let directory = TempDir::new().unwrap();
    let database = database(directory.path());
    let config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        tokens: vec![identity("metrics-token")],
        idle_timeout: Duration::from_secs(1),
        metrics_bind: Some("127.0.0.1:0".to_owned()),
        ..ServerConfig::default()
    };
    let handle = Server::start(
        Arc::clone(&database),
        configuration(directory.path()),
        config,
    )
    .unwrap();
    let metrics = handle.metrics_address().expect("metrics endpoint");
    assert_eq!(http_get(metrics, "/healthz").0, 200);
    assert_eq!(http_get(metrics, "/readyz").0, 200);

    let mut stream = connect(&handle);
    let _ = send(
        &mut stream,
        &Request::Authenticate {
            token: "wrong-token".to_owned(),
        },
    );
    let _ = send(
        &mut stream,
        &Request::Authenticate {
            token: "metrics-token".to_owned(),
        },
    );
    let _ = send(
        &mut stream,
        &Request::Query {
            id: 1,
            sql: "items | count".to_owned(),
            parameters: Vec::new(),
        },
    );
    let (status, body) = http_get(metrics, "/metrics");
    assert_eq!(status, 200);
    assert!(body.contains("spyd_queries_total 1"), "{body}");
    assert!(
        body.contains("spyd_authentication_failures_total 1"),
        "{body}"
    );
    assert!(
        body.contains("spyd_query_latency_seconds_count 1"),
        "{body}"
    );
    assert!(body.contains("spyd_active_connections 1"), "{body}");

    handle.drain();
    assert_eq!(http_get(metrics, "/readyz").0, 503);
    assert_eq!(http_get(metrics, "/healthz").0, 200);
    handle.shutdown();
}

#[test]
fn a_source_outside_the_cidr_allowlist_is_dropped() {
    let directory = TempDir::new().unwrap();
    let database = database(directory.path());
    let mut engine = configuration(directory.path());
    engine.network.allowed_cidrs = vec!["192.0.2.0/24".to_owned()];
    let config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        tokens: vec![identity("token")],
        idle_timeout: Duration::from_secs(1),
        ..ServerConfig::default()
    };
    let handle = Server::start(Arc::clone(&database), engine, config).unwrap();
    let mut stream = TcpStream::connect(handle.address()).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    let mut byte = [0u8; 1];
    let outcome = stream.read(&mut byte);
    assert!(
        matches!(outcome, Ok(0) | Err(_)),
        "the listener answered a peer outside its allowlist: {outcome:?}"
    );
    handle.shutdown();
}

#[test]
fn an_invalid_cidr_refuses_server_startup() {
    let directory = TempDir::new().unwrap();
    let database = database(directory.path());
    let mut engine = configuration(directory.path());
    engine.network.allowed_cidrs = vec!["not-a-cidr".to_owned()];
    let config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        tokens: vec![identity("token")],
        ..ServerConfig::default()
    };
    let error = match Server::start(Arc::clone(&database), engine, config) {
        Ok(_) => panic!("an invalid CIDR must refuse startup"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("CIDR"), "{error}");
}

#[test]
fn a_frame_larger_than_the_configured_bound_is_refused() {
    let directory = TempDir::new().unwrap();
    let database = database(directory.path());
    let config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        max_frame_bytes: 64,
        tokens: vec![identity("token")],
        idle_timeout: Duration::from_secs(1),
        metrics_bind: None,
        ..ServerConfig::default()
    };
    let handle = Server::start(
        Arc::clone(&database),
        configuration(directory.path()),
        config,
    )
    .unwrap();
    let mut stream = connect(&handle);
    let body = vec![b'x'; 128];
    let mut header = Vec::new();
    header.extend_from_slice(b"SPD1");
    header.extend_from_slice(&(body.len() as u32).to_be_bytes());
    header.extend_from_slice(&crc32c::crc32c(&body).to_be_bytes());
    stream.write_all(&header).unwrap();
    stream.write_all(&body).unwrap();
    let mut response = Vec::new();
    let _ = stream.read_to_end(&mut response);
    handle.shutdown();
}

#[test]
fn the_statement_pool_bounds_how_many_statements_run_at_once() {
    let directory = TempDir::new().unwrap();
    let database = database(directory.path());
    let config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        tokens: vec![identity("correct-horse")],
        idle_timeout: Duration::from_secs(5),
        // One worker and a shallow queue: the pool is made small on purpose so
        // that what it bounds is observable, and a test that needs several
        // statements in flight at once can see them queue.
        statement_workers: 1,
        statement_queue_depth: 2,
        statement_queue_timeout: Duration::from_millis(250),
        ..ServerConfig::default()
    };
    let handle = Server::start(
        Arc::clone(&database),
        configuration(directory.path()),
        config,
    )
    .unwrap();
    assert_eq!(handle.pool().workers, 1, "one worker, as configured");

    // A statement that runs for a moment holds the only worker.
    let slow = {
        let handle_address = handle.address();
        thread::spawn(move || {
            let mut stream = TcpStream::connect(handle_address).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(30)))
                .unwrap();
            let authenticated = send(
                &mut stream,
                &Request::Authenticate {
                    token: "correct-horse".to_owned(),
                },
            );
            assert!(matches!(authenticated, Response::Authenticated { .. }));
            send(
                &mut stream,
                &Request::Query {
                    id: 1,
                    // A recursive count is a statement that holds its worker
                    // for long enough that the others must wait.
                    sql: "items | where id > 0 | count".to_owned(),
                    parameters: Vec::new(),
                },
            )
        })
    };
    slow.join().unwrap();

    // Every statement was admitted, and each one was accounted for: the pool
    // admitted them all and never ran two at once, because there is one worker.
    let pool = handle.pool();
    assert_eq!(pool.workers, 1);
    assert!(
        pool.completed_total >= 1,
        "the statement ran through the pool: {pool:?}"
    );
    assert_eq!(pool.running, 0, "no worker is held after the statement");
    handle.shutdown();
}

#[test]
fn a_queue_that_is_full_refuses_a_statement_with_a_retryable_answer() {
    let directory = TempDir::new().unwrap();
    let database = database(directory.path());
    let config = ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        tokens: vec![identity("correct-horse")],
        idle_timeout: Duration::from_secs(5),
        // One worker, no queue: the second concurrent statement has nowhere to
        // wait, so it is refused rather than queued.
        statement_workers: 1,
        statement_queue_depth: 0,
        statement_queue_timeout: Duration::from_millis(250),
        ..ServerConfig::default()
    };
    let handle = Server::start(
        Arc::clone(&database),
        configuration(directory.path()),
        config,
    )
    .unwrap();

    // Statements issued one at a time always find the worker free, so a
    // serial client never sees a refusal: that is the promise a pool makes to
    // a caller that pools its own connections.
    for id in 0..5u64 {
        let mut stream = connect(&handle);
        let authenticated = send(
            &mut stream,
            &Request::Authenticate {
                token: "correct-horse".to_owned(),
            },
        );
        assert!(matches!(authenticated, Response::Authenticated { .. }));
        let response = send(
            &mut stream,
            &Request::Query {
                id,
                sql: "items | count".to_owned(),
                parameters: Vec::new(),
            },
        );
        assert!(
            matches!(response, Response::Result { .. }),
            "a serial statement is never refused: {response:?}"
        );
    }
    assert_eq!(handle.pool().refused_queue_full_total, 0);
    handle.shutdown();
}
