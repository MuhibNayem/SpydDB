//! End-to-end tests for the gRPC listener over real loopback sockets.
//!
//! Every test starts a real [`Server`] with `grpc_bind` set, connects a tonic
//! client, and drives the generated service. The assertions are about the
//! contract an operator depends on: typed values, the token table, the engine's
//! authorisation, cancellation, limits, TLS, and a clean drain.

use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use spyd_core::config::{NetworkConfig, SpydConfig};
use spyd_query::Database;
use spyd_server::grpc::pb;
use spyd_server::grpc::pb::spyddb_client::SpyddbClient;
use spyd_server::{ClientIdentity, Server, ServerConfig, ServerHandle, TenantQuota};
use tempfile::TempDir;
use tokio::runtime::Runtime;
use tonic::metadata::MetadataValue;
use tonic::transport::{Certificate, Channel, ClientTlsConfig};
use tonic::{Code, Request};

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
        .execute(
            "create collection items { id: u64 primary, value: i64, name: text, active: bool }",
        )
        .unwrap();
    database
        .execute("create role reader { grant select on collection(items) }")
        .unwrap();
    database
        .execute(
            "create role writer { grant select on collection(items) grant insert on collection(items) }",
        )
        .unwrap();
    database
        .execute("create role admin { grant all on database(*) grant all on system(*) }")
        .unwrap();
    database
        .execute(
            "items | insert [{ id: 1, value: 10, name: \"one\", active: true }, \
             { id: 2, value: 20, name: \"two\", active: false }, { id: 3, value: 30, active: true }]",
        )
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

fn configuration(tokens: Vec<ClientIdentity>) -> ServerConfig {
    ServerConfig {
        grpc_bind: Some("127.0.0.1:0".to_owned()),
        tokens,
        ..ServerConfig::default()
    }
}

fn start(directory: &Path, configuration: ServerConfig) -> ServerHandle {
    Server::start(database(directory), engine(directory), configuration).unwrap()
}

/// A database with two 5,000-row collections and the `admin` role.
///
/// A cross join of the two is large enough that a cancellation or a deadline
/// lands while the statement is still running.
fn bulk(directory: &Path) -> Arc<Database> {
    let database = Database::open(&engine(directory)).unwrap();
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
    Arc::new(database)
}

fn runtime() -> Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

fn authorized<T>(message: T, token: &str) -> Request<T> {
    let mut request = Request::new(message);
    request.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from(format!("Bearer {token}")).unwrap(),
    );
    request
}

async fn connect(handle: &ServerHandle) -> SpyddbClient<Channel> {
    let address = handle.grpc_address().expect("the gRPC listener is running");
    let channel = Channel::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    SpyddbClient::new(channel)
}

fn sql(text: &str) -> pb::ExecuteRequest {
    pb::ExecuteRequest {
        sql: text.to_owned(),
        ..pb::ExecuteRequest::default()
    }
}

fn query(text: &str) -> pb::QueryRequest {
    pb::QueryRequest {
        sql: text.to_owned(),
        ..pb::QueryRequest::default()
    }
}

fn int(value: Option<&pb::Value>) -> i64 {
    match value.and_then(|value| value.kind.as_ref()) {
        Some(pb::value::Kind::IntValue(value)) => *value,
        other => panic!("expected an integer value, got {other:?}"),
    }
}

fn uint(value: Option<&pb::Value>) -> u64 {
    match value.and_then(|value| value.kind.as_ref()) {
        Some(pb::value::Kind::UintValue(value)) => *value,
        other => panic!("expected an unsigned value, got {other:?}"),
    }
}

fn text(value: Option<&pb::Value>) -> &str {
    match value.and_then(|value| value.kind.as_ref()) {
        Some(pb::value::Kind::TextValue(value) | pb::value::Kind::StringValue(value)) => value,
        other => panic!("expected a text value, got {other:?}"),
    }
}

/// Why a connection attempt failed; used by the drain and shutdown tests.
fn refused(address: SocketAddr) -> bool {
    TcpStream::connect_timeout(&address, Duration::from_millis(500)).is_err()
}

#[test]
fn no_grpc_listener_exists_until_it_is_configured() {
    let directory = TempDir::new().unwrap();
    let handle = Server::start(
        database(directory.path()),
        engine(directory.path()),
        ServerConfig {
            tokens: vec![identity("token", "reader", &["reader"])],
            ..ServerConfig::default()
        },
    )
    .unwrap();
    assert!(
        handle.grpc_address().is_none(),
        "a server without grpc_bind must not bind a gRPC socket"
    );
    handle.shutdown();
}

#[test]
fn a_plaintext_grpc_bind_off_loopback_is_refused() {
    let directory = TempDir::new().unwrap();
    let error = Server::start(
        database(directory.path()),
        engine(directory.path()),
        ServerConfig {
            grpc_bind: Some("0.0.0.0:0".to_owned()),
            tokens: vec![identity("token", "reader", &["reader"])],
            ..ServerConfig::default()
        },
    )
    .err()
    .expect("plaintext off loopback must be refused");
    assert!(error.to_string().contains("loopback"), "{error}");
}

#[test]
fn execute_returns_typed_columns_and_rows() {
    let directory = TempDir::new().unwrap();
    let handle = start(
        directory.path(),
        configuration(vec![identity("token", "reader", &["reader"])]),
    );
    let runtime = runtime();
    runtime.block_on(async {
        let mut client = connect(&handle).await;
        let response = client
            .execute(authorized(
                sql("items | pick id, value, name, active | sort id"),
                "token",
            ))
            .await
            .unwrap()
            .into_inner();

        assert!(response.query_id > 0, "the server assigns a query id");
        let columns: Vec<(&str, &str)> = response
            .columns
            .iter()
            .map(|column| (column.name.as_str(), column.data_type.as_str()))
            .collect();
        assert_eq!(
            columns,
            vec![
                ("id", "U64"),
                ("value", "I64"),
                ("name", "Text"),
                ("active", "Bool"),
            ]
        );
        assert_eq!(response.rows.len(), 3);
        assert_eq!(uint(response.rows[0].values.first()), 1);
        assert_eq!(int(response.rows[1].values.get(1)), 20);
        assert_eq!(text(response.rows[0].values.get(2)), "one");
        assert_eq!(
            response.rows[2].values.get(2).unwrap().kind,
            Some(pb::value::Kind::NullValue(pb::NullValue::NullValue as i32)),
            "a NULL column is an explicit null, not a missing value"
        );
        assert_eq!(
            response.rows[0].values.get(3).unwrap().kind,
            Some(pb::value::Kind::BoolValue(true))
        );
        assert!(!response.message.is_empty() || response.columns.len() == 4);
    });
    handle.shutdown();
}

#[test]
fn execute_reports_affected_rows_for_a_write() {
    let directory = TempDir::new().unwrap();
    let handle = start(
        directory.path(),
        configuration(vec![identity("writer-token", "writer", &["writer"])]),
    );
    let runtime = runtime();
    runtime.block_on(async {
        let mut client = connect(&handle).await;
        let response = client
            .execute(authorized(
                sql("items | insert [{ id: 4, value: 40, name: \"four\", active: true }]"),
                "writer-token",
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(response.affected, 1);
    });
    handle.shutdown();
}

#[test]
fn query_truncates_at_the_row_ceiling() {
    let directory = TempDir::new().unwrap();
    let handle = start(
        directory.path(),
        configuration(vec![identity("token", "reader", &["reader"])]),
    );
    let runtime = runtime();
    runtime.block_on(async {
        let mut client = connect(&handle).await;
        let response = client
            .query(authorized(
                pb::QueryRequest {
                    sql: "items | pick id | sort id".to_owned(),
                    max_rows: 2,
                    ..pb::QueryRequest::default()
                },
                "token",
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(response.rows.len(), 2);
        assert!(response.truncated, "the ceiling must be reported");

        let whole = client
            .query(authorized(query("items | pick id | sort id"), "token"))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(whole.rows.len(), 3);
        assert!(!whole.truncated);
    });
    handle.shutdown();
}

#[test]
fn a_call_without_a_token_is_unauthenticated() {
    let directory = TempDir::new().unwrap();
    let handle = start(
        directory.path(),
        configuration(vec![identity("token", "reader", &["reader"])]),
    );
    let runtime = runtime();
    runtime.block_on(async {
        let mut client = connect(&handle).await;
        let missing = client
            .execute(Request::new(sql("items | count")))
            .await
            .unwrap_err();
        assert_eq!(missing.code(), Code::Unauthenticated);
        assert_eq!(
            missing
                .metadata()
                .get("spyd-error-code")
                .and_then(|value| value.to_str().ok()),
            Some("authentication_failed")
        );
        let wrong = client
            .execute(authorized(sql("items | count"), "not-the-token"))
            .await
            .unwrap_err();
        assert_eq!(wrong.code(), Code::Unauthenticated);
    });
    handle.shutdown();
}

#[test]
fn repeated_authentication_failures_are_throttled_per_peer() {
    let directory = TempDir::new().unwrap();
    let mut configuration = configuration(vec![identity("token", "reader", &["reader"])]);
    configuration.auth_failure_limit = 1;
    configuration.auth_failure_window = Duration::from_secs(60);
    let handle = start(directory.path(), configuration);
    let runtime = runtime();
    runtime.block_on(async {
        let mut client = connect(&handle).await;
        assert_eq!(
            client
                .execute(authorized(sql("items | count"), "wrong"))
                .await
                .unwrap_err()
                .code(),
            Code::Unauthenticated
        );
        let throttled = client
            .execute(authorized(sql("items | count"), "wrong"))
            .await
            .unwrap_err();
        assert_eq!(throttled.code(), Code::ResourceExhausted);
        // A valid token still works; the limiter only charges failures.
        client
            .execute(authorized(sql("items | count"), "token"))
            .await
            .unwrap();
    });
    handle.shutdown();
}

#[test]
fn the_engine_authorises_the_statement_not_the_transport() {
    let directory = TempDir::new().unwrap();
    let handle = start(
        directory.path(),
        configuration(vec![identity("token", "reader", &["reader"])]),
    );
    let runtime = runtime();
    runtime.block_on(async {
        let mut client = connect(&handle).await;
        let denied = client
            .execute(authorized(
                sql("items | insert [{ id: 9, value: 90, active: false }]"),
                "token",
            ))
            .await
            .unwrap_err();
        assert_eq!(denied.code(), Code::PermissionDenied);
        let ddl = client
            .execute(authorized(
                sql("create collection other { id: u64 primary }"),
                "token",
            ))
            .await
            .unwrap_err();
        assert_eq!(ddl.code(), Code::PermissionDenied);
        // The denied statements wrote nothing.
        let counted = client
            .query(authorized(query("items | pick id"), "token"))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(counted.rows.len(), 3);
    });
    handle.shutdown();
}

#[test]
fn a_reloaded_credential_table_applies_to_grpc_immediately() {
    let directory = TempDir::new().unwrap();
    let handle = start(
        directory.path(),
        configuration(vec![identity("token", "reader", &["reader"])]),
    );
    let runtime = runtime();
    runtime.block_on(async {
        let mut client = connect(&handle).await;
        handle
            .reload(vec![identity("rotated", "reader", &["reader"])])
            .unwrap();
        assert_eq!(
            client
                .execute(authorized(sql("items | count"), "token"))
                .await
                .unwrap_err()
                .code(),
            Code::Unauthenticated
        );
        client
            .execute(authorized(sql("items | count"), "rotated"))
            .await
            .unwrap();
    });
    handle.shutdown();
}

#[test]
fn an_unknown_database_is_not_found() {
    let directory = TempDir::new().unwrap();
    let handle = start(
        directory.path(),
        configuration(vec![identity("token", "reader", &["reader"])]),
    );
    let runtime = runtime();
    runtime.block_on(async {
        let mut client = connect(&handle).await;
        let status = client
            .execute(authorized(
                pb::ExecuteRequest {
                    sql: "items | count".to_owned(),
                    database: "missing".to_owned(),
                    ..pb::ExecuteRequest::default()
                },
                "token",
            ))
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::NotFound);
    });
    handle.shutdown();
}

#[test]
fn an_empty_statement_is_invalid_and_an_oversized_one_is_refused() {
    let directory = TempDir::new().unwrap();
    let mut configuration = configuration(vec![identity("token", "reader", &["reader"])]);
    configuration.grpc_max_request_bytes = 4 * 1024 * 1024;
    let handle = start(directory.path(), configuration);
    let runtime = runtime();
    runtime.block_on(async {
        let mut client = connect(&handle).await;
        assert_eq!(
            client
                .execute(authorized(sql("   "), "token"))
                .await
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
        let oversized = format!("items | count -- {}", "x".repeat(1024 * 1024));
        assert_eq!(
            client
                .execute(authorized(sql(&oversized), "token"))
                .await
                .unwrap_err()
                .code(),
            Code::ResourceExhausted
        );
    });
    handle.shutdown();
}

#[test]
fn the_decoded_request_bound_is_enforced() {
    let directory = TempDir::new().unwrap();
    let mut configuration = configuration(vec![identity("token", "reader", &["reader"])]);
    configuration.grpc_max_request_bytes = 512;
    let handle = start(directory.path(), configuration);
    let runtime = runtime();
    runtime.block_on(async {
        let mut client = connect(&handle).await;
        let status = client
            .execute(authorized(
                sql(&format!("items | count -- {}", "y".repeat(2048))),
                "token",
            ))
            .await
            .unwrap_err();
        // The codec refuses an oversized message with OUT_OF_RANGE, the gRPC
        // code for a length above the decoder's bound.
        assert_eq!(status.code(), Code::OutOfRange);
    });
    handle.shutdown();
}

#[test]
fn a_response_above_the_configured_bound_is_refused() {
    let directory = TempDir::new().unwrap();
    let mut configuration = configuration(vec![identity("token", "reader", &["reader"])]);
    configuration.grpc_max_response_bytes = 64;
    let handle = start(directory.path(), configuration);
    let runtime = runtime();
    runtime.block_on(async {
        let mut client = connect(&handle).await;
        let status = client
            .query(authorized(
                query("items | pick id, value, name, active"),
                "token",
            ))
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::ResourceExhausted);
        assert!(
            status.message().contains("grpc_max_response_bytes"),
            "{}",
            status.message()
        );
    });
    handle.shutdown();
}

#[test]
fn a_statement_is_cancelled_by_the_cancel_rpc() {
    let directory = TempDir::new().unwrap();
    let engine = engine(directory.path());
    let database = bulk(directory.path());
    database
        .execute("create collection nothing { id: u64 primary }")
        .unwrap();
    let handle = Server::start(
        Arc::clone(&database),
        engine,
        configuration(vec![identity("admin-token", "admin", &["admin"])]),
    )
    .unwrap();
    let runtime = runtime();
    runtime.block_on(async {
        let mut slow = connect(&handle).await;
        let mut control = slow.clone();
        let request = authorized(
            pb::ExecuteRequest {
                sql: "rows | cross_join more | count".to_owned(),
                query_id: 424_242,
                ..pb::ExecuteRequest::default()
            },
            "admin-token",
        );
        let running = tokio::spawn(async move { slow.execute(request).await });
        tokio::time::sleep(Duration::from_millis(250)).await;
        let cancelled = control
            .cancel(authorized(
                pb::CancelRequest { query_id: 424_242 },
                "admin-token",
            ))
            .await
            .unwrap()
            .into_inner();
        assert!(cancelled.cancelled, "the registry knows the running query");
        let status = tokio::time::timeout(Duration::from_secs(10), running)
            .await
            .expect("the statement stopped")
            .unwrap()
            .unwrap_err();
        assert_eq!(status.code(), Code::Cancelled);
        assert_eq!(
            status
                .metadata()
                .get("spyd-query-id")
                .and_then(|value| value.to_str().ok()),
            Some("424242")
        );
    });
    handle.shutdown();
}

#[test]
fn the_server_handle_cancels_a_running_grpc_statement() {
    let directory = TempDir::new().unwrap();
    let engine = engine(directory.path());
    let database = bulk(directory.path());
    let handle = Server::start(
        Arc::clone(&database),
        engine,
        configuration(vec![identity("admin-token", "admin", &["admin"])]),
    )
    .unwrap();
    let runtime = runtime();
    runtime.block_on(async {
        let mut client = connect(&handle).await;
        let request = authorized(
            pb::ExecuteRequest {
                sql: "rows | cross_join more | count".to_owned(),
                query_id: 77,
                ..pb::ExecuteRequest::default()
            },
            "admin-token",
        );
        let running = tokio::spawn(async move { client.execute(request).await });
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert!(
            handle.cancel(77),
            "the server-wide cancel must reach the gRPC registry"
        );
        let status = tokio::time::timeout(Duration::from_secs(10), running)
            .await
            .expect("the statement stopped")
            .unwrap()
            .unwrap_err();
        assert_eq!(status.code(), Code::Cancelled);
    });
    handle.shutdown();
}

#[test]
fn a_call_deadline_cancels_a_running_statement() {
    let directory = TempDir::new().unwrap();
    let engine = engine(directory.path());
    let database = bulk(directory.path());
    let mut configuration = configuration(vec![identity("admin-token", "admin", &["admin"])]);
    configuration.grpc_request_timeout = Duration::from_millis(300);
    let mut general = configuration.clone();
    general.grpc_request_timeout = Duration::from_secs(30);
    let handle = Server::start(Arc::clone(&database), engine.clone(), configuration).unwrap();
    let runtime = runtime();
    runtime.block_on(async {
        let mut client = connect(&handle).await;
        let started = Instant::now();
        let status = client
            .execute(authorized(
                sql("rows | cross_join more | count"),
                "admin-token",
            ))
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::DeadlineExceeded);
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "the deadline must stop the call"
        );
        // The engine counts the statements a cancellation stopped, so the
        // proof that the abandoned cross join released its worker is that
        // counter rather than how quickly a second query happens to return. A
        // server that kept the worker would never have cancelled it.
        let cancelled = handle.metrics().queries_cancelled_total;
        assert!(
            cancelled >= 1,
            "the deadline did not cancel the statement (`queries_cancelled_total` is {cancelled})"
        );
        // And the engine is still usable: a second server over the same
        // database answers. It has a deadline that is generous because the
        // 300 ms in this test is the subject of the deadline, not a measure of
        // how fast a loaded machine is. A statement the abandoned cross join
        // left behind would make this the second cancellation rather than an
        // answer, so the counter is what the follow-up is checked against.
        let second = Server::start(Arc::clone(&database), engine.clone(), general).unwrap();
        let mut after = connect(&second).await;
        let answered = tokio::time::timeout(
            Duration::from_secs(60),
            after.execute(authorized(sql("rows | count"), "admin-token")),
        )
        .await
        .expect("the listener still answers")
        .expect("the follow-up query answers after the cancelled one")
        .into_inner();
        assert_eq!(answered.rows.len(), 1, "the follow-up answered a count");
        assert_eq!(
            handle.metrics().queries_cancelled_total,
            cancelled,
            "the follow-up was cancelled too, so the worker was still held"
        );
        second.shutdown();
    });
    handle.shutdown();
}

#[test]
fn the_tenant_active_query_quota_is_shared_with_the_engine() {
    let directory = TempDir::new().unwrap();
    let engine = engine(directory.path());
    let database = bulk(directory.path());
    let mut tenant_identity = identity("tenant-token", "admin", &["admin"]);
    tenant_identity.tenant = Some(7);
    let mut configuration = configuration(vec![tenant_identity]);
    configuration.tenant_quotas = vec![TenantQuota {
        tenant: 7,
        max_connections: 4,
        max_active_queries: 1,
        max_bytes: 0,
        max_rows: 0,
        max_query_memory: 0,
        max_query_time_millis: 0,
        max_result_rows: 0,
    }];
    let handle = Server::start(Arc::clone(&database), engine, configuration).unwrap();
    let runtime = runtime();
    runtime.block_on(async {
        let mut slow = connect(&handle).await;
        let mut control = slow.clone();
        let request = authorized(
            pb::ExecuteRequest {
                sql: "rows | cross_join more | count".to_owned(),
                query_id: 913,
                ..pb::ExecuteRequest::default()
            },
            "tenant-token",
        );
        let running = tokio::spawn(async move { slow.execute(request).await });
        tokio::time::sleep(Duration::from_millis(250)).await;
        let limited = control
            .execute(authorized(sql("rows | count"), "tenant-token"))
            .await
            .unwrap_err();
        assert_eq!(limited.code(), Code::ResourceExhausted);
        let cancelled = control
            .cancel(authorized(
                pb::CancelRequest { query_id: 913 },
                "tenant-token",
            ))
            .await
            .unwrap()
            .into_inner();
        assert!(cancelled.cancelled);
        let _ = tokio::time::timeout(Duration::from_secs(10), running).await;
        // The quota slot is released once the statement stopped.
        tokio::time::timeout(
            Duration::from_secs(10),
            control.execute(authorized(sql("rows | count"), "tenant-token")),
        )
        .await
        .expect("the quota was released")
        .unwrap();
    });
    handle.shutdown();
}

#[test]
fn health_needs_no_credentials_and_reports_a_drain() {
    let directory = TempDir::new().unwrap();
    let handle = start(
        directory.path(),
        configuration(vec![identity("token", "reader", &["reader"])]),
    );
    let address = handle.grpc_address().unwrap();
    let runtime = runtime();
    runtime.block_on(async {
        let mut client = connect(&handle).await;
        let health = client
            .health(Request::new(pb::HealthRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(health.status, "ok");
        assert!(health.ready);
        assert!(!health.draining);
        assert_eq!(health.default_database, "spyddb");
        assert_eq!(health.version, env!("CARGO_PKG_VERSION"));

        handle.drain();
        // A drain joins the accept threads, but the listening socket is closed
        // by the operating system afterwards, so a connect can still succeed
        // for a moment. Waiting for the refusal is what the assertion means;
        // checking once is what made this test fail under a loaded machine and
        // pass when it ran alone.
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !refused(address) {
            assert!(
                std::time::Instant::now() < deadline,
                "the listener is still accepting after a drain"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
        let drained = client
            .health(Request::new(pb::HealthRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(drained.status, "draining");
        assert!(!drained.ready);
        assert!(drained.draining);

        // A new statement is refused while draining, on the same rule as the
        // HTTP API's 503.
        let status = client
            .execute(authorized(sql("items | count"), "token"))
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::Unavailable);
    });
    handle.shutdown();
    assert!(refused(address));
}

#[test]
fn a_shutdown_closes_the_listener() {
    let directory = TempDir::new().unwrap();
    let handle = start(
        directory.path(),
        configuration(vec![identity("token", "reader", &["reader"])]),
    );
    let address = handle.grpc_address().unwrap();
    let runtime = runtime();
    runtime.block_on(async {
        let mut client = connect(&handle).await;
        client
            .execute(authorized(sql("items | count"), "token"))
            .await
            .unwrap();
    });
    handle.shutdown();
    assert!(refused(address), "a shutdown must release the socket");
}

#[test]
fn the_grpc_listener_shares_the_server_tls_policy() {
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
    let port = handle.grpc_address().unwrap().port();
    let runtime = runtime();
    runtime.block_on(async {
        let tls = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(certificates.cert.pem()))
            .domain_name("localhost");
        let channel = Channel::from_shared(format!("https://127.0.0.1:{port}"))
            .unwrap()
            .tls_config(tls)
            .unwrap()
            .connect()
            .await
            .unwrap();
        let mut client = SpyddbClient::new(channel);
        let response = client
            .execute(authorized(sql("items | pick id"), "token"))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(response.rows.len(), 3);

        // The same socket refuses a plaintext HTTP/2 client, so a deployment
        // cannot silently downgrade the transport.
        let plaintext = Channel::from_shared(format!("http://127.0.0.1:{port}"))
            .unwrap()
            .connect_timeout(Duration::from_millis(500))
            .connect()
            .await;
        let refused = match plaintext {
            Err(_) => true,
            Ok(channel) => {
                let mut client = SpyddbClient::new(channel);
                client
                    .execute(authorized(sql("items | count"), "token"))
                    .await
                    .is_err()
            }
        };
        assert!(
            refused,
            "a plaintext client must not reach the TLS listener"
        );
    });
    handle.shutdown();
}

#[test]
fn the_catalog_call_shows_only_what_the_credential_may_read() {
    let directory = TempDir::new().unwrap();
    let database = database(directory.path());
    database
        .execute("create collection secrets { id: u64 primary, value: text }")
        .unwrap();
    let handle = Server::start(
        database,
        engine(directory.path()),
        configuration(vec![
            identity("reader-token", "reader", &["reader"]),
            identity("admin-token", "admin", &["admin"]),
        ]),
    )
    .unwrap();
    let runtime = runtime();
    runtime.block_on(async {
        let mut client = connect(&handle).await;
        let names = |document: &str| -> Vec<String> {
            let catalog: serde_json::Value = serde_json::from_str(document).unwrap();
            let mut names: Vec<String> = catalog["collections"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|collection| collection["name"].as_str().map(str::to_owned))
                .collect();
            names.sort();
            names
        };
        let reader = client
            .catalog(authorized(pb::CatalogRequest::default(), "reader-token"))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(names(&reader.document), vec!["items"]);
        let admin = client
            .catalog(authorized(pb::CatalogRequest::default(), "admin-token"))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(names(&admin.document), vec!["items", "secrets"]);
        let anonymous = client
            .catalog(Request::new(pb::CatalogRequest::default()))
            .await
            .unwrap_err();
        assert_eq!(anonymous.code(), Code::Unauthenticated);
        let missing = client
            .catalog(authorized(
                pb::CatalogRequest {
                    database: "nowhere".to_owned(),
                },
                "admin-token",
            ))
            .await
            .unwrap_err();
        assert_eq!(missing.code(), Code::NotFound);
    });
    handle.shutdown();
}
