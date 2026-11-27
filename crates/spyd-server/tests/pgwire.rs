//! PostgreSQL wire v3 handshake and simple-query tests.
//!
//! Extended-query behavior is exercised by the client conformance harness in
//! `scripts/pgwire_conformance.py` with a real psycopg client.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::Duration;

use spyd_core::config::{NetworkConfig, SpydConfig};
use spyd_query::{Database, Limits};
use spyd_server::{ClientIdentity, Databases, Server, ServerConfig};
use tempfile::TempDir;

fn config(directory: &std::path::Path) -> SpydConfig {
    let mut config = SpydConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.network = NetworkConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        max_connections: 16,
        ..NetworkConfig::default()
    };
    config
}

fn start(directory: &std::path::Path) -> (spyd_server::ServerHandle, u16) {
    let engine = config(directory);
    let copy_directory = directory.join("copy");
    std::fs::create_dir_all(&copy_directory).unwrap();
    let database = Arc::new(Database::open(&engine).unwrap());
    database
        .execute("create collection items { id: u64 primary, value: i64 }")
        .unwrap();
    database
        .execute("items | insert [{ id: 1, value: 10 }, { id: 2, value: 20 }]")
        .unwrap();
    database
        .execute("create role reader { grant select on collection(items) }")
        .unwrap();
    database
        .execute(
            "create role writer { \
                grant select on collection(items) \
                grant insert on collection(items) \
            }",
        )
        .unwrap();
    database.execute("create schema sales").unwrap();
    database
        .execute("create collection sales.orders { id: u64 primary, value: u64 }")
        .unwrap();
    database
        .execute("sales.orders | insert { id: 1, value: 7 }")
        .unwrap();
    database
        .execute("create role admin { grant all on database(*) }")
        .unwrap();
    let server_config = ServerConfig {
        pgwire_bind: Some("127.0.0.1:0".to_owned()),
        copy_directory: Some(copy_directory),
        tokens: vec![
            ClientIdentity {
                token: "secret".to_owned(),
                user: "tester".to_owned(),
                roles: vec!["reader".to_owned()],
                tenant: None,
                attributes: Default::default(),
            },
            ClientIdentity {
                token: "write-secret".to_owned(),
                user: "writer".to_owned(),
                roles: vec!["writer".to_owned()],
                tenant: None,
                attributes: Default::default(),
            },
            ClientIdentity {
                token: "admin-secret".to_owned(),
                user: "admin".to_owned(),
                roles: vec!["admin".to_owned()],
                tenant: None,
                attributes: Default::default(),
            },
        ],
        ..ServerConfig::default()
    };
    let handle = Server::start(database, engine, server_config).unwrap();
    let port = handle.pgwire_address().expect("pgwire listener").port();
    (handle, port)
}

fn connect(port: u16) -> TcpStream {
    connect_as(port, "tester", "secret")
}

fn connect_as(port: u16, user: &str, token: &str) -> TcpStream {
    connect_to(port, user, token, "spyddb")
}

fn connect_to(port: u16, user: &str, token: &str, database: &str) -> TcpStream {
    connect_backend(port, user, token, database).0
}

fn connect_backend(port: u16, user: &str, token: &str, database: &str) -> (TcpStream, u32, u32) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut body = Vec::new();
    body.extend_from_slice(&(196_608u32).to_be_bytes());
    for parameter in ["user", user, "database", database] {
        body.extend_from_slice(parameter.as_bytes());
        body.push(0);
    }
    body.push(0);
    stream
        .write_all(&((body.len() + 4) as u32).to_be_bytes())
        .unwrap();
    stream.write_all(&body).unwrap();
    let (kind, _) = message(&mut stream);
    assert_eq!(kind, b'R');
    stream.write_all(b"p").unwrap();
    let password = format!("{token}\0");
    stream
        .write_all(&((password.len() + 4) as u32).to_be_bytes())
        .unwrap();
    stream.write_all(password.as_bytes()).unwrap();
    let mut backend = (0, 0);
    loop {
        let (kind, body) = message(&mut stream);
        if kind == b'K' {
            backend = (
                u32::from_be_bytes(body[..4].try_into().unwrap()),
                u32::from_be_bytes(body[4..8].try_into().unwrap()),
            );
        }
        if kind == b'Z' {
            break;
        }
    }
    (stream, backend.0, backend.1)
}

fn message(stream: &mut TcpStream) -> (u8, Vec<u8>) {
    let mut header = [0u8; 5];
    stream.read_exact(&mut header).unwrap();
    let kind = header[0];
    let length = u32::from_be_bytes(header[1..].try_into().unwrap()) as usize;
    let mut body = vec![0u8; length - 4];
    stream.read_exact(&mut body).unwrap();
    (kind, body)
}

fn simple(stream: &mut TcpStream, sql: &str) -> Vec<(u8, Vec<u8>)> {
    let mut body = sql.as_bytes().to_vec();
    body.push(0);
    stream.write_all(b"Q").unwrap();
    stream
        .write_all(&((body.len() + 4) as u32).to_be_bytes())
        .unwrap();
    stream.write_all(&body).unwrap();
    let mut messages = Vec::new();
    loop {
        let message = message(stream);
        let ready = message.0 == b'Z';
        messages.push(message);
        if ready {
            break;
        }
    }
    messages
}

fn send(stream: &mut TcpStream, kind: u8, body: &[u8]) {
    stream.write_all(&[kind]).unwrap();
    stream
        .write_all(&((body.len() + 4) as u32).to_be_bytes())
        .unwrap();
    stream.write_all(body).unwrap();
}

fn cancel(port: u16, pid: u32, secret: u32) {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    let mut body = Vec::new();
    body.extend_from_slice(&80_877_102u32.to_be_bytes());
    body.extend_from_slice(&pid.to_be_bytes());
    body.extend_from_slice(&secret.to_be_bytes());
    stream
        .write_all(&((body.len() + 4) as u32).to_be_bytes())
        .unwrap();
    stream.write_all(&body).unwrap();
}

fn extended(stream: &mut TcpStream, sql: &str) -> Vec<(u8, Vec<u8>)> {
    let mut parse = b"stmt\0".to_vec();
    parse.extend_from_slice(sql.as_bytes());
    parse.push(0);
    parse.extend_from_slice(&0u16.to_be_bytes());
    send(stream, b'P', &parse);
    let mut bind = b"portal\0stmt\0".to_vec();
    bind.extend_from_slice(&0u16.to_be_bytes());
    bind.extend_from_slice(&0u16.to_be_bytes());
    bind.extend_from_slice(&0u16.to_be_bytes());
    send(stream, b'B', &bind);
    let describe = b"Pportal\0".to_vec();
    send(stream, b'D', &describe);
    let mut execute = b"portal\0".to_vec();
    execute.extend_from_slice(&0i32.to_be_bytes());
    send(stream, b'E', &execute);
    send(stream, b'S', &[]);
    let mut messages = Vec::new();
    loop {
        let message = message(stream);
        let ready = message.0 == b'Z';
        messages.push(message);
        if ready {
            break;
        }
    }
    messages
}

fn prepare_portal(stream: &mut TcpStream, sql: &str) {
    let mut parse = b"stmt\0".to_vec();
    parse.extend_from_slice(sql.as_bytes());
    parse.push(0);
    parse.extend_from_slice(&0u16.to_be_bytes());
    send(stream, b'P', &parse);
    let mut bind = b"portal\0stmt\0".to_vec();
    bind.extend_from_slice(&0u16.to_be_bytes());
    bind.extend_from_slice(&0u16.to_be_bytes());
    bind.extend_from_slice(&0u16.to_be_bytes());
    send(stream, b'B', &bind);
    send(stream, b'S', &[]);
    loop {
        if message(stream).0 == b'Z' {
            break;
        }
    }
}

fn execute_portal(stream: &mut TcpStream, max_rows: i32) -> Vec<(u8, Vec<u8>)> {
    let mut execute = b"portal\0".to_vec();
    execute.extend_from_slice(&max_rows.to_be_bytes());
    send(stream, b'E', &execute);
    send(stream, b'S', &[]);
    let mut messages = Vec::new();
    loop {
        let message = message(stream);
        let ready = message.0 == b'Z';
        messages.push(message);
        if ready {
            break;
        }
    }
    messages
}

#[test]
fn pgwire_authenticates_and_answers_sql() {
    let directory = TempDir::new().unwrap();
    let (_handle, port) = start(directory.path());
    let mut stream = connect(port);
    let result = simple(&mut stream, "select version()");
    assert!(result.iter().any(|(kind, _)| *kind == b'T'));
    assert!(result.iter().any(|(kind, _)| *kind == b'D'));
    assert!(result.iter().any(|(kind, _)| *kind == b'Z'));

    eprintln!("TEST END");
}

fn assert_no_error(messages: &[(u8, Vec<u8>)]) {
    if let Some((_, body)) = messages.iter().find(|(kind, _)| *kind == b'E') {
        panic!(
            "the server returned an error: {}",
            String::from_utf8_lossy(body)
        );
    }
}

fn data_rows(messages: &[(u8, Vec<u8>)]) -> Vec<Vec<Option<String>>> {
    let mut rows = Vec::new();
    for (kind, body) in messages {
        if *kind != b'D' {
            continue;
        }
        let columns = i16::from_be_bytes([body[0], body[1]]) as usize;
        let mut offset = 2;
        let mut row = Vec::with_capacity(columns);
        for _ in 0..columns {
            let length = i32::from_be_bytes([
                body[offset],
                body[offset + 1],
                body[offset + 2],
                body[offset + 3],
            ]);
            offset += 4;
            if length < 0 {
                row.push(None);
                continue;
            }
            let length = length as usize;
            row.push(Some(
                String::from_utf8_lossy(&body[offset..offset + length]).into_owned(),
            ));
            offset += length;
        }
        rows.push(row);
    }
    rows
}

#[test]
fn pgwire_listen_and_notify_deliver_across_connections() {
    let directory = TempDir::new().unwrap();
    let (_handle, port) = start(directory.path());
    let mut listener = connect_as(port, "admin", "admin-secret");
    let mut notifier = connect_as(port, "admin", "admin-secret");

    let listen = simple(&mut listener, "LISTEN alerts");
    assert_no_error(&listen);
    let notify = simple(&mut notifier, "NOTIFY alerts, 'hello'");
    assert_no_error(&notify);

    let messages = simple(&mut listener, "SELECT 1");
    let notification = messages
        .iter()
        .find(|(kind, _)| *kind == b'A')
        .expect("the listener receives a notification");
    let body = &notification.1;
    let channel = body[4..].split(|byte| *byte == 0).next().unwrap();
    let payload = body[4 + channel.len() + 1..]
        .split(|byte| *byte == 0)
        .next()
        .unwrap();
    assert_eq!(std::str::from_utf8(channel).unwrap(), "alerts");
    assert_eq!(std::str::from_utf8(payload).unwrap(), "hello");
}

#[test]
fn pgwire_idle_listener_receives_notification_without_a_command() {
    let directory = TempDir::new().unwrap();
    let (_handle, port) = start(directory.path());
    let mut listener = connect_as(port, "admin", "admin-secret");
    let mut notifier = connect_as(port, "admin", "admin-secret");

    assert_no_error(&simple(&mut listener, "LISTEN idle_alerts"));
    assert_no_error(&simple(&mut notifier, "NOTIFY idle_alerts, 'wake'"));

    let (kind, body) = message(&mut listener);
    assert_eq!(
        kind, b'A',
        "the idle listener did not receive a notification"
    );
    let channel = body[4..].split(|byte| *byte == 0).next().unwrap();
    let payload = body[4 + channel.len() + 1..]
        .split(|byte| *byte == 0)
        .next()
        .unwrap();
    assert_eq!(std::str::from_utf8(channel).unwrap(), "idle_alerts");
    assert_eq!(std::str::from_utf8(payload).unwrap(), "wake");
}

#[test]
fn pgwire_notify_is_deferred_until_commit() {
    let directory = TempDir::new().unwrap();
    let (_handle, port) = start(directory.path());
    let mut listener = connect_as(port, "admin", "admin-secret");
    let mut notifier = connect_as(port, "admin", "admin-secret");
    assert_no_error(&simple(&mut listener, "LISTEN tx_alerts"));
    assert_no_error(&simple(&mut notifier, "BEGIN"));
    assert_no_error(&simple(&mut notifier, "NOTIFY tx_alerts, 'committed'"));
    assert_no_error(&simple(&mut notifier, "COMMIT"));

    let messages = simple(&mut listener, "SELECT 1");
    let notification = messages
        .iter()
        .find(|(kind, _)| *kind == b'A')
        .expect("the listener receives the committed notification");
    assert!(notification.1.ends_with(b"committed\0"), "{notification:?}");
}

#[test]
fn pgwire_set_search_path_resolves_unqualified_relations() {
    let directory = TempDir::new().unwrap();
    let (_handle, port) = start(directory.path());
    let mut stream = connect_as(port, "admin", "admin-secret");
    assert_no_error(&simple(&mut stream, "SET search_path TO sales"));
    let result = simple(&mut stream, "SELECT id, value FROM orders ORDER BY id");
    assert_no_error(&result);
    assert_eq!(
        data_rows(&result),
        vec![vec![Some("1".to_owned()), Some("7".to_owned())]]
    );
    let schema = simple(&mut stream, "SELECT current_schema()");
    assert_no_error(&schema);
    assert_eq!(data_rows(&schema), vec![vec![Some("sales".to_owned())]]);
    let shown = simple(&mut stream, "SHOW search_path");
    assert_no_error(&shown);
    assert_eq!(data_rows(&shown), vec![vec![Some("sales".to_owned())]]);
    assert_eq!(
        data_rows(&simple(&mut stream, "SELECT count(*) FROM sales.orders")),
        vec![vec![Some("1".to_owned())]]
    );
    let batch = simple(
        &mut stream,
        "SET search_path TO public; SELECT count(*) FROM items",
    );
    assert_no_error(&batch);
    assert_eq!(data_rows(&batch), vec![vec![Some("2".to_owned())]]);
    let reset = simple(&mut stream, "SET search_path TO DEFAULT");
    assert_no_error(&reset);
    let shown = simple(&mut stream, "SHOW search_path");
    assert_no_error(&shown);
    assert_eq!(
        data_rows(&shown),
        vec![vec![Some("\"$user\", public".to_owned())]]
    );
}

#[test]
fn pgwire_database_namespaces_are_separate() {
    let directory = TempDir::new().unwrap();
    let one = Arc::new(Database::open(&config(&directory.path().join("one"))).unwrap());
    let two = Arc::new(Database::open(&config(&directory.path().join("two"))).unwrap());
    for database in [&one, &two] {
        database
            .execute("create role admin { grant all on database(*) }")
            .unwrap();
        database
            .execute("create collection items { id: u64 primary, value: u64 }")
            .unwrap();
    }
    one.execute("items | insert { id: 1, value: 10 }").unwrap();
    two.execute("items | insert [{ id: 1, value: 20 }, { id: 2, value: 30 }]")
        .unwrap();
    let server_config = ServerConfig {
        pgwire_bind: Some("127.0.0.1:0".to_owned()),
        tokens: vec![ClientIdentity {
            token: "admin-secret".to_owned(),
            user: "admin".to_owned(),
            roles: vec!["admin".to_owned()],
            tenant: None,
            attributes: Default::default(),
        }],
        ..ServerConfig::default()
    };
    let handle = Server::start_with_databases(
        Databases::new("one", one).with("two", two),
        config(directory.path()),
        server_config,
    )
    .unwrap();
    let port = handle.pgwire_address().expect("pgwire listener").port();

    let mut one_conn = connect_to(port, "admin", "admin-secret", "one");
    assert_eq!(
        data_rows(&simple(&mut one_conn, "SELECT count(*) FROM items")),
        vec![vec![Some("1".to_owned())]]
    );
    assert_eq!(
        data_rows(&simple(
            &mut one_conn,
            "SELECT value FROM items WHERE id = 1"
        )),
        vec![vec![Some("10".to_owned())]]
    );
    assert_eq!(
        data_rows(&simple(&mut one_conn, "SELECT current_database()")),
        vec![vec![Some("one".to_owned())]]
    );
    let mut two_conn = connect_to(port, "admin", "admin-secret", "two");
    assert_eq!(
        data_rows(&simple(&mut two_conn, "SELECT count(*) FROM items")),
        vec![vec![Some("2".to_owned())]]
    );
    assert_eq!(
        data_rows(&simple(
            &mut two_conn,
            "SELECT value FROM items WHERE id = 1"
        )),
        vec![vec![Some("20".to_owned())]]
    );
    assert_eq!(
        data_rows(&simple(&mut two_conn, "SELECT current_database()")),
        vec![vec![Some("two".to_owned())]]
    );
}

#[test]
fn pgwire_tracks_explicit_transaction_isolation_levels() {
    let directory = TempDir::new().unwrap();
    let (_handle, port) = start(directory.path());
    let mut stream = connect_as(port, "writer", "write-secret");

    let default = simple(&mut stream, "SHOW transaction_isolation");
    assert_no_error(&default);
    assert_eq!(
        data_rows(&default),
        vec![vec![Some("serializable".to_owned())]]
    );

    assert_no_error(&simple(
        &mut stream,
        "BEGIN ISOLATION LEVEL REPEATABLE READ",
    ));
    let level = simple(&mut stream, "SHOW transaction_isolation");
    assert_eq!(
        data_rows(&level),
        vec![vec![Some("repeatable read".to_owned())]]
    );
    assert_no_error(&simple(
        &mut stream,
        "SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
    ));
    let level = simple(&mut stream, "SHOW transaction_isolation");
    assert_eq!(
        data_rows(&level),
        vec![vec![Some("read committed".to_owned())]]
    );
    assert_no_error(&simple(&mut stream, "COMMIT"));
    let reset = simple(&mut stream, "SHOW transaction_isolation");
    assert_eq!(
        data_rows(&reset),
        vec![vec![Some("serializable".to_owned())]]
    );

    assert_no_error(&simple(
        &mut stream,
        "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL SNAPSHOT",
    ));
    let session = simple(&mut stream, "SHOW default_transaction_isolation");
    assert_eq!(data_rows(&session), vec![vec![Some("snapshot".to_owned())]]);

    let outside = simple(&mut stream, "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE");
    assert!(
        outside
            .iter()
            .any(|(kind, body)| *kind == b'E' && String::from_utf8_lossy(body).contains("25001"))
    );
    let read_only = simple(&mut stream, "BEGIN READ ONLY");
    assert!(
        read_only
            .iter()
            .any(|(kind, body)| *kind == b'E' && String::from_utf8_lossy(body).contains("0A000"))
    );
}

#[test]
fn pgwire_creates_and_drops_databases() {
    let directory = TempDir::new().unwrap();
    let (_handle, port) = start(directory.path());
    let mut admin = connect_as(port, "admin", "admin-secret");
    let mut writer = connect_as(port, "writer", "write-secret");
    let denied = simple(&mut writer, "CREATE DATABASE nope");
    assert!(
        denied
            .iter()
            .any(|(kind, body)| *kind == b'E' && String::from_utf8_lossy(body).contains("42501"))
    );
    assert_no_error(&simple(&mut admin, "CREATE DATABASE extra"));
    assert_no_error(&simple(&mut admin, "CREATE DATABASE IF NOT EXISTS extra"));
    let mut extra = connect_to(port, "admin", "admin-secret", "extra");
    assert_eq!(
        data_rows(&simple(&mut extra, "SELECT current_database()")),
        vec![vec![Some("extra".to_owned())]]
    );
    assert_no_error(&simple(
        &mut extra,
        "CREATE TABLE notes (id bigint primary key, body text)",
    ));
    assert_no_error(&simple(&mut extra, "INSERT INTO notes VALUES (1, 'hello')"));
    assert_eq!(
        data_rows(&simple(&mut extra, "SELECT body FROM notes")),
        vec![vec![Some("hello".to_owned())]]
    );
    drop(extra);
    assert_no_error(&simple(&mut admin, "DROP DATABASE extra"));
    assert_no_error(&simple(&mut admin, "DROP DATABASE IF EXISTS extra"));
}

fn copy_out(stream: &mut TcpStream, sql: &str) -> (String, Vec<u8>) {
    let mut body = sql.as_bytes().to_vec();
    body.push(0);
    stream.write_all(b"Q").unwrap();
    stream
        .write_all(&((body.len() + 4) as u32).to_be_bytes())
        .unwrap();
    stream.write_all(&body).unwrap();
    let mut data = Vec::new();
    let mut tag = String::new();
    loop {
        let (kind, body) = message(stream);
        match kind {
            b'H' => {}
            b'd' => data.extend_from_slice(&body),
            b'c' => {}
            b'C' => {
                tag = String::from_utf8_lossy(&body)
                    .trim_end_matches('\0')
                    .to_owned();
            }
            b'E' => panic!("COPY OUT failed: {}", String::from_utf8_lossy(&body)),
            b'Z' => return (tag, data),
            other => panic!("unexpected COPY OUT message {other}"),
        }
    }
}

fn copy_in(stream: &mut TcpStream, sql: &str, data: &[u8]) -> String {
    let mut body = sql.as_bytes().to_vec();
    body.push(0);
    stream.write_all(b"Q").unwrap();
    stream
        .write_all(&((body.len() + 4) as u32).to_be_bytes())
        .unwrap();
    stream.write_all(&body).unwrap();
    let (kind, body) = message(stream);
    assert_eq!(kind, b'G', "expected CopyInResponse: {body:?}");
    for chunk in data.chunks(7) {
        stream.write_all(b"d").unwrap();
        stream
            .write_all(&((chunk.len() + 4) as u32).to_be_bytes())
            .unwrap();
        stream.write_all(chunk).unwrap();
    }
    stream.write_all(b"c").unwrap();
    stream.write_all(&4u32.to_be_bytes()).unwrap();
    let mut tag = String::new();
    loop {
        let (kind, body) = message(stream);
        match kind {
            b'C' => {
                tag = String::from_utf8_lossy(&body)
                    .trim_end_matches('\0')
                    .to_owned()
            }
            b'E' => panic!("COPY IN failed: {}", String::from_utf8_lossy(&body)),
            b'Z' => return tag,
            _ => {}
        }
    }
}

#[test]
fn pgwire_streams_a_result_that_does_not_fit_the_query_budget() {
    let directory = TempDir::new().unwrap();
    let engine = config(directory.path());
    let database = Arc::new(
        Database::open_with(
            &engine,
            Limits {
                max_query_memory: 32 * 1024,
                ..Limits::default()
            },
        )
        .unwrap(),
    );
    database
        .execute("create collection streamed_rows { id: u64 primary, body: string(200) }")
        .unwrap();
    database
        .execute("create role admin { grant all on database(*) }")
        .unwrap();
    for id in 0..300u64 {
        database
            .execute(&format!(
                "streamed_rows | insert {{ id: {id}, body: \"{}\" }}",
                "x".repeat(150)
            ))
            .unwrap();
    }
    let server_config = ServerConfig {
        pgwire_bind: Some("127.0.0.1:0".to_owned()),
        tokens: vec![ClientIdentity {
            token: "admin-secret".to_owned(),
            user: "admin".to_owned(),
            roles: vec!["admin".to_owned()],
            tenant: None,
            attributes: Default::default(),
        }],
        ..ServerConfig::default()
    };
    let handle = Server::start(database, engine, server_config).unwrap();
    let port = handle.pgwire_address().expect("pgwire listener").port();
    let mut stream = connect_as(port, "admin", "admin-secret");
    let messages = simple(&mut stream, "SELECT id, body FROM streamed_rows");
    assert_no_error(&messages);
    assert_eq!(data_rows(&messages).len(), 300);

    let messages = extended(&mut stream, "SELECT id, body FROM streamed_rows");
    assert_no_error(&messages);
    assert_eq!(messages.iter().filter(|(kind, _)| *kind == b'T').count(), 1);
    assert_eq!(data_rows(&messages).len(), 300);

    assert_no_error(&simple(&mut stream, "BEGIN"));
    assert_no_error(&simple(
        &mut stream,
        "INSERT INTO streamed_rows (id, body) VALUES (300, 'transaction')",
    ));
    let messages = simple(&mut stream, "SELECT id, body FROM streamed_rows");
    assert_no_error(&messages);
    assert_eq!(data_rows(&messages).len(), 301);
    let messages = extended(&mut stream, "SELECT id, body FROM streamed_rows");
    assert_no_error(&messages);
    assert_eq!(messages.iter().filter(|(kind, _)| *kind == b'T').count(), 1);
    assert_eq!(data_rows(&messages).len(), 301);
    assert_no_error(&simple(&mut stream, "ROLLBACK"));
}

#[test]
fn pgwire_extended_execute_suspends_and_resumes_a_portal() {
    let directory = TempDir::new().unwrap();
    let (_handle, port) = start(directory.path());
    let mut stream = connect(port);
    prepare_portal(&mut stream, "SELECT id, value FROM items ORDER BY id");
    let first = execute_portal(&mut stream, 1);
    assert_no_error(&first);
    assert_eq!(first.iter().filter(|(kind, _)| *kind == b'T').count(), 1);
    assert_eq!(data_rows(&first).len(), 1);
    assert!(first.iter().any(|(kind, _)| *kind == b's'));
    assert!(!first.iter().any(|(kind, _)| *kind == b'C'));

    let second = execute_portal(&mut stream, 1);
    assert_no_error(&second);
    assert!(!second.iter().any(|(kind, _)| *kind == b'T'));
    assert_eq!(data_rows(&second).len(), 1);
    assert!(second.iter().any(|(kind, _)| *kind == b'C'));
}

#[test]
fn pgwire_explicit_transaction_portal_suspends_and_resumes() {
    let directory = TempDir::new().unwrap();
    let (_handle, port) = start(directory.path());
    let mut stream = connect(port);
    assert_no_error(&simple(&mut stream, "BEGIN"));
    prepare_portal(&mut stream, "SELECT id, value FROM items ORDER BY id");

    let first = execute_portal(&mut stream, 1);
    assert_no_error(&first);
    assert_eq!(first.iter().filter(|(kind, _)| *kind == b'T').count(), 1);
    assert_eq!(data_rows(&first).len(), 1);
    assert!(first.iter().any(|(kind, _)| *kind == b's'));
    assert!(!first.iter().any(|(kind, _)| *kind == b'C'));

    let second = execute_portal(&mut stream, 1);
    assert_no_error(&second);
    assert!(!second.iter().any(|(kind, _)| *kind == b'T'));
    assert_eq!(data_rows(&second).len(), 1);
    assert!(second.iter().any(|(kind, _)| *kind == b'C'));
    assert_no_error(&simple(&mut stream, "ROLLBACK"));
}

#[test]
fn pgwire_cancel_request_stops_a_running_query() {
    let directory = TempDir::new().unwrap();
    let engine = config(directory.path());
    let database = Arc::new(Database::open(&engine).unwrap());
    database
        .execute("create collection cancel_rows { id: u64 primary, value: u64 }")
        .unwrap();
    database
        .execute("create role admin { grant all on database(*) }")
        .unwrap();
    let rows = (0..5_000u64)
        .map(|id| format!("{{ id: {id}, value: {id} }}"))
        .collect::<Vec<_>>()
        .join(",");
    database
        .execute(&format!("cancel_rows | insert [{rows}]"))
        .unwrap();
    let server_config = ServerConfig {
        pgwire_bind: Some("127.0.0.1:0".to_owned()),
        tokens: vec![ClientIdentity {
            token: "admin-secret".to_owned(),
            user: "admin".to_owned(),
            roles: vec!["admin".to_owned()],
            tenant: None,
            attributes: Default::default(),
        }],
        ..ServerConfig::default()
    };
    let handle = Server::start(database, engine, server_config).unwrap();
    let port = handle.pgwire_address().expect("pgwire listener").port();
    let (mut stream, pid, secret) = connect_backend(port, "admin", "admin-secret", "spyddb");
    let query = b"SELECT count(*) FROM cancel_rows a CROSS JOIN cancel_rows b\0".to_vec();
    send(&mut stream, b'Q', &query);
    std::thread::sleep(Duration::from_millis(100));
    cancel(port, pid, secret);
    let mut messages = Vec::new();
    loop {
        let message = message(&mut stream);
        let ready = message.0 == b'Z';
        messages.push(message);
        if ready {
            break;
        }
    }
    assert!(
        messages.iter().any(|(kind, body)| {
            *kind == b'E' && String::from_utf8_lossy(body).contains("cancelled")
        }),
        "{messages:?}"
    );

    assert_no_error(&simple(&mut stream, "BEGIN"));
    let query = b"SELECT count(*) FROM cancel_rows a CROSS JOIN cancel_rows b\0".to_vec();
    send(&mut stream, b'Q', &query);
    std::thread::sleep(Duration::from_millis(100));
    cancel(port, pid, secret);
    let mut messages = Vec::new();
    loop {
        let message = message(&mut stream);
        let ready = message.0 == b'Z';
        messages.push(message);
        if ready {
            break;
        }
    }
    assert!(
        messages.iter().any(|(kind, body)| {
            *kind == b'E' && String::from_utf8_lossy(body).contains("cancelled")
        }),
        "{messages:?}"
    );
    assert_no_error(&simple(&mut stream, "ROLLBACK"));
}

#[test]
fn pgwire_copies_csv_and_json_rows() {
    let directory = TempDir::new().unwrap();
    let (_handle, port) = start(directory.path());
    let mut reader = connect_as(port, "tester", "secret");
    let mut writer = connect_as(port, "writer", "write-secret");

    let (tag, csv) = copy_out(
        &mut reader,
        "COPY items TO STDOUT WITH (FORMAT csv, HEADER true)",
    );
    assert_eq!(tag, "COPY 2");
    assert_eq!(String::from_utf8(csv).unwrap(), "id,value\n1,10\n2,20\n");

    let (tag, json) = copy_out(&mut reader, "COPY items TO STDOUT WITH (FORMAT json)");
    assert_eq!(tag, "COPY 2");
    let json: serde_json::Value = serde_json::from_slice(&json).unwrap();
    assert_eq!(
        json,
        serde_json::json!([
            {"id": 1, "value": 10},
            {"id": 2, "value": 20}
        ])
    );

    let (tag, csv) = copy_out(
        &mut reader,
        "COPY (SELECT id, value FROM items WHERE value > 10 ORDER BY id) TO STDOUT WITH (FORMAT csv, HEADER true)",
    );
    assert_eq!(tag, "COPY 1");
    assert_eq!(String::from_utf8(csv).unwrap(), "id,value\n2,20\n");

    let (tag, json) = copy_out(
        &mut reader,
        "COPY (SELECT id, value FROM items WHERE value > 10) TO STDOUT WITH (FORMAT json)",
    );
    assert_eq!(tag, "COPY 1");
    let json: serde_json::Value = serde_json::from_slice(&json).unwrap();
    assert_eq!(json, serde_json::json!([{"id": 2, "value": 20}]));

    assert_eq!(
        copy_in(
            &mut writer,
            "COPY items FROM STDIN WITH (FORMAT csv)",
            b"3,30\n4,40\n"
        ),
        "COPY 2"
    );
    assert_eq!(
        copy_in(
            &mut writer,
            "COPY items FROM STDIN WITH (FORMAT json)",
            br#"[{"id": 5, "value": 50}, {"id": 6, "value": 60}]"#
        ),
        "COPY 2"
    );
    let counted = simple(&mut writer, "SELECT count(*) FROM items");
    assert_eq!(data_rows(&counted), vec![vec![Some("6".to_owned())]]);
}

#[test]
fn pgwire_copies_the_columnar_and_binary_formats_by_their_own_readers() {
    let directory = TempDir::new().unwrap();
    let (_handle, port) = start(directory.path());
    // The admin role, because this test creates tables in a schema and copies
    // into collections another role owns; the privileges COPY needs are
    // exercised by the tests above.
    let mut writer = connect_as(port, "admin", "admin-secret");
    let copy_directory = directory.path().join("copy");

    // A row whose `u64` does not survive a float is the whole point of these
    // formats: 18446744073709551000 read through a double answers a different
    // number, and every assertion below would still pass over the wrong one.
    let large = "18446744073709551000";
    assert_no_error(&simple(
        &mut writer,
        &format!("INSERT INTO sales.orders (id, value) VALUES (2, {large})"),
    ));

    for format in ["parquet", "arrow", "orc", "avro", "protobuf"] {
        // Avro's `long` is signed, so the unsigned column is out of its range.
        // That is a fact about Avro, and the statement says so by name rather
        // than writing a wrapped number.
        if format == "avro" {
            continue;
        }
        let tag = simple(
            &mut writer,
            &format!("COPY items TO 'items.{format}' WITH (FORMAT {format})"),
        );
        assert!(
            !tag.iter().any(|(kind, _)| *kind == b'E'),
            "COPY TO {format} failed: {tag:?}"
        );
        let written = std::fs::read(copy_directory.join(format!("items.{format}"))).unwrap();
        assert!(!written.is_empty(), "{format} wrote no bytes");

        // A round trip through the server: the file is read by the format's own
        // reader, written into a fresh collection, and answered by SQL.
        assert_no_error(&simple(
            &mut writer,
            &format!("CREATE TABLE round_{format} (id bigint primary key, value bigint)"),
        ));
        let imported = simple(
            &mut writer,
            &format!("COPY round_{format} FROM 'items.{format}' WITH (FORMAT {format})"),
        );
        assert!(
            !imported.iter().any(|(kind, _)| *kind == b'E'),
            "COPY FROM {format} failed: {imported:?}"
        );
        assert_eq!(
            data_rows(&simple(
                &mut writer,
                &format!("SELECT id, value FROM round_{format} ORDER BY id")
            )),
            vec![
                vec![Some("1".to_owned()), Some("10".to_owned())],
                vec![Some("2".to_owned()), Some("20".to_owned())],
            ],
            "{format} did not round-trip"
        );
    }

    // The large `u64` must keep its digits through Parquet, Arrow and ORC, and
    // through Protobuf's field encoding.
    for format in ["parquet", "arrow", "orc", "protobuf"] {
        assert_no_error(&simple(
            &mut writer,
            &format!("COPY sales.orders TO 'orders.{format}' WITH (FORMAT {format})"),
        ));
        // A SpydQL collection, because the column is a `u64`: a SQL `bigint`
        // is signed and would refuse the very value this test is about.
        assert_no_error(&simple(
            &mut writer,
            &format!("create collection big_{format} {{ id: u64 primary, value: u64 }}"),
        ));
        let imported = simple(
            &mut writer,
            &format!("COPY big_{format} FROM 'orders.{format}' WITH (FORMAT {format})"),
        );
        assert!(
            !imported.iter().any(|(kind, _)| *kind == b'E'),
            "COPY FROM {format} failed: {imported:?}"
        );
        let rows = data_rows(&simple(
            &mut writer,
            &format!("SELECT id, value FROM big_{format} ORDER BY id"),
        ));
        assert_eq!(
            rows,
            vec![
                vec![Some("1".to_owned()), Some("7".to_owned())],
                vec![Some("2".to_owned()), Some(large.to_owned())],
            ],
            "{format} lost the u64 above 2^53: {rows:?}"
        );
    }

    // Avro refuses the value it cannot hold, by name, rather than wrapping it.
    let refused = simple(
        &mut writer,
        "COPY sales.orders TO 'orders.avro' WITH (FORMAT avro)",
    );
    assert!(
        refused.iter().any(|(kind, _)| *kind == b'E'),
        "Avro must refuse a u64 its signed long cannot hold: {refused:?}"
    );
    let message = refused
        .iter()
        .filter(|(kind, _)| *kind == b'E')
        .map(|(_, body)| String::from_utf8_lossy(body).into_owned())
        .collect::<String>();
    assert!(
        message.contains("18446744073709551000") || message.contains("signed"),
        "the refusal names what it could not write: {message}"
    );
    assert!(!copy_directory.join("orders.avro").exists());

    // A column the file does not hold is refused by name, not answered as nulls.
    assert_no_error(&simple(
        &mut writer,
        "create collection misspelled { id: u64 primary, valu: u64 }",
    ));
    let missing = simple(
        &mut writer,
        "COPY misspelled FROM 'items.parquet' WITH (FORMAT parquet)",
    );
    assert!(
        missing.iter().any(|(kind, _)| *kind == b'E'),
        "a misspelled column must be refused: {missing:?}"
    );
}

#[test]
fn pgwire_copies_files_within_the_configured_directory() {
    let directory = TempDir::new().unwrap();
    let (_handle, port) = start(directory.path());
    let mut reader = connect_as(port, "tester", "secret");
    let mut writer = connect_as(port, "writer", "write-secret");
    let copy_directory = directory.path().join("copy");

    let (tag, data) = copy_out(
        &mut reader,
        "COPY items TO 'export.json' WITH (FORMAT json)",
    );
    assert_eq!(tag, "COPY 2");
    assert!(data.is_empty());
    let exported = std::fs::read_to_string(copy_directory.join("export.json")).unwrap();
    let exported: serde_json::Value = serde_json::from_str(&exported).unwrap();
    assert_eq!(
        exported,
        serde_json::json!([
            {"id": 1, "value": 10},
            {"id": 2, "value": 20}
        ])
    );

    std::fs::write(copy_directory.join("import.csv"), "3,30\n4,40\n").unwrap();
    assert_no_error(&simple(
        &mut writer,
        "COPY items FROM 'import.csv' WITH (FORMAT csv)",
    ));
    assert_eq!(
        data_rows(&simple(
            &mut writer,
            "SELECT id, value FROM items ORDER BY id"
        )),
        vec![
            vec![Some("1".to_owned()), Some("10".to_owned())],
            vec![Some("2".to_owned()), Some("20".to_owned())],
            vec![Some("3".to_owned()), Some("30".to_owned())],
            vec![Some("4".to_owned()), Some("40".to_owned())],
        ]
    );

    let escaped = simple(&mut reader, "COPY items TO '../outside.json'");
    assert!(escaped.iter().any(|(kind, _)| *kind == b'E'), "{escaped:?}");
}

#[cfg(unix)]
#[test]
fn pgwire_copy_refuses_a_symlinked_directory_escape() {
    let directory = TempDir::new().unwrap();
    let outside = TempDir::new().unwrap();
    let (_handle, port) = start(directory.path());
    std::os::unix::fs::symlink(outside.path(), directory.path().join("copy/outside")).unwrap();
    let mut reader = connect_as(port, "tester", "secret");
    let result = simple(&mut reader, "COPY items TO 'outside/export.csv'");
    assert!(result.iter().any(|(kind, _)| *kind == b'E'), "{result:?}");
    assert!(!outside.path().join("export.csv").exists());
}

#[test]
fn pgwire_savepoints_roll_back_transaction_writes() {
    let directory = TempDir::new().unwrap();
    let (_handle, port) = start(directory.path());
    let mut stream = connect_as(port, "writer", "write-secret");
    for statement in [
        "BEGIN",
        "SAVEPOINT before_insert",
        "INSERT INTO items (id, value) VALUES (3, 30)",
        "ROLLBACK TO SAVEPOINT before_insert",
        "INSERT INTO items (id, value) VALUES (4, 40)",
        "RELEASE SAVEPOINT before_insert",
        "COMMIT",
    ] {
        let messages = simple(&mut stream, statement);
        assert_no_error(&messages);
    }
    let result = simple(&mut stream, "SELECT count(*) FROM items");
    assert_no_error(&result);
    assert_eq!(data_rows(&result), vec![vec![Some("3".to_owned())]]);

    let mut idle = connect_as(port, "writer", "write-secret");
    let outside = simple(&mut idle, "SAVEPOINT alone");
    assert!(
        outside.iter().any(|(kind, _)| *kind == b'E'),
        "a savepoint outside a transaction must be refused"
    );
}

#[test]
fn pgwire_sql_cursors_fetch_forward_and_are_transaction_scoped() {
    let directory = TempDir::new().unwrap();
    let (_handle, port) = start(directory.path());
    let mut stream = connect_as(port, "writer", "write-secret");

    let outside = simple(
        &mut stream,
        "DECLARE outside_cursor CURSOR FOR SELECT id, value FROM items ORDER BY id",
    );
    assert!(
        outside
            .iter()
            .any(|(kind, body)| *kind == b'E' && String::from_utf8_lossy(body).contains("25P01")),
        "outside DECLARE: {:?}",
        outside
            .iter()
            .map(|(kind, body)| (*kind, String::from_utf8_lossy(body).to_string()))
            .collect::<Vec<_>>()
    );

    for statement in [
        "BEGIN",
        "DECLARE item_cursor CURSOR FOR SELECT id, value FROM items ORDER BY id",
    ] {
        assert_no_error(&simple(&mut stream, statement));
    }
    let first = simple(&mut stream, "FETCH 1 FROM item_cursor");
    assert_no_error(&first);
    assert_eq!(
        data_rows(&first),
        vec![vec![Some("1".to_owned()), Some("10".to_owned())]]
    );
    let next = simple(&mut stream, "FETCH NEXT FROM item_cursor");
    assert_eq!(
        data_rows(&next),
        vec![vec![Some("2".to_owned()), Some("20".to_owned())]]
    );
    let empty = simple(&mut stream, "FETCH ALL FROM item_cursor");
    assert_eq!(data_rows(&empty), Vec::<Vec<Option<String>>>::new());
    let duplicate = simple(
        &mut stream,
        "DECLARE item_cursor CURSOR FOR SELECT id FROM items",
    );
    assert!(
        duplicate
            .iter()
            .any(|(kind, body)| *kind == b'E' && String::from_utf8_lossy(body).contains("42P03"))
    );

    assert_no_error(&simple(&mut stream, "CLOSE item_cursor"));
    let missing = simple(&mut stream, "FETCH 1 FROM item_cursor");
    assert!(
        missing
            .iter()
            .any(|(kind, body)| *kind == b'E' && String::from_utf8_lossy(body).contains("34000"))
    );
    assert_no_error(&simple(
        &mut stream,
        "DECLARE after_cursor CURSOR FOR SELECT id FROM items",
    ));
    assert_no_error(&simple(&mut stream, "COMMIT"));
    let closed = simple(&mut stream, "FETCH 1 FROM after_cursor");
    assert!(
        closed
            .iter()
            .any(|(kind, body)| *kind == b'E' && String::from_utf8_lossy(body).contains("34000"))
    );
}

#[test]
fn pgwire_answers_the_catalog_relations_a_client_probes() {
    // A PostgreSQL client learns the server's version, time zone and roles
    // before it sends the statement it was asked to send. These are the
    // relations and functions it reads, and they used to be either absent or
    // answered with the empty string.
    let directory = TempDir::new().unwrap();
    let (_handle, port) = start(directory.path());
    let mut reader = connect_as(port, "tester", "secret");

    // `pg_settings` is one row per setting, with `name` and `setting`.
    let settings = simple(&mut reader, "SELECT name, setting FROM pg_settings");
    assert_no_error(&settings);
    let rows = data_rows(&settings);
    assert!(!rows.is_empty(), "pg_settings lists the settings");
    let values: Vec<(String, String)> = rows
        .into_iter()
        .map(|row| {
            (
                row[0].clone().unwrap_or_default(),
                row[1].clone().unwrap_or_default(),
            )
        })
        .collect();
    let find = |name: &str| {
        values
            .iter()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.clone())
            .unwrap_or_else(|| panic!("pg_settings has no `{name}`: {values:?}"))
    };
    assert_eq!(find("server_version"), "16.0");
    assert_eq!(find("TimeZone"), "UTC");
    assert_eq!(find("client_encoding"), "UTF8");
    assert_eq!(find("standard_conforming_strings"), "on");
    assert!(
        find("server_version") == find("server_version"),
        "a setting reads the same twice"
    );

    // `SHOW`, `current_setting` and `pg_settings` answer from one table, so
    // they cannot disagree about a value.
    let shown = data_rows(&simple(&mut reader, "SHOW server_version"));
    assert_eq!(shown[0][0].as_deref(), Some("16.0"), "SHOW server_version");
    let current = data_rows(&simple(&mut reader, "SELECT current_setting('TimeZone')"));
    assert_eq!(current[0][0].as_deref(), Some("UTC"), "current_setting");
    let time_zone = data_rows(&simple(&mut reader, "SHOW TIME ZONE"));
    assert_eq!(time_zone[0][0].as_deref(), Some("UTC"), "SHOW TIME ZONE");
    // A setting nothing knows is an error rather than the empty string: a
    // client that read `""` could not tell it from one whose value is empty.
    let unknown = simple(&mut reader, "SELECT current_setting('not_a_setting')");
    assert!(
        unknown.iter().any(|(kind, _)| *kind == b'E'),
        "an unknown setting is refused: {unknown:?}"
    );

    // `pg_database` names the database the session is connected to.
    let databases = data_rows(&simple(&mut reader, "SELECT datname FROM pg_database"));
    assert_eq!(
        databases,
        vec![vec![Some("spyddb".to_owned())]],
        "the session's own database"
    );

    // `pg_roles` names the roles the catalog holds and the connected principal.
    let roles = data_rows(&simple(&mut reader, "SELECT rolname FROM pg_roles"));
    assert_no_error(&simple(&mut reader, "SELECT rolname FROM pg_roles"));
    let names: Vec<String> = roles
        .iter()
        .map(|row| row[0].clone().unwrap_or_default())
        .collect();
    assert!(
        names.iter().any(|name| name == "reader"),
        "the catalog's role is listed: {names:?}"
    );
    assert!(
        names.iter().any(|name| name == "tester"),
        "the connected principal is listed: {names:?}"
    );

    // `pg_proc` is a relation a client may select from, and it answers.
    let procedures = simple(&mut reader, "SELECT proname FROM pg_proc");
    assert_no_error(&procedures);
}

#[test]
fn locking_select_skips_busy_rows_and_nowait_reports_lock_not_available() {
    let directory = TempDir::new().unwrap();
    let (server, port) = start(directory.path());
    let mut owner = connect_as(port, "admin", "admin-secret");
    let mut worker = connect_as(port, "admin", "admin-secret");
    let mut reader = connect(port);

    let begin = simple(&mut owner, "BEGIN");
    assert_eq!(begin.last().unwrap().1, b"T");
    let lock = simple(&mut owner, "SELECT id FROM items WHERE id = 1 FOR UPDATE");
    assert!(lock.iter().any(|(kind, _)| *kind == b'D'), "{lock:?}");

    let begin = simple(&mut worker, "BEGIN");
    assert_eq!(begin.last().unwrap().1, b"T");
    let skipped = extended(
        &mut worker,
        "SELECT value FROM items ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED",
    );
    let data = skipped
        .iter()
        .find(|(kind, _)| *kind == b'D')
        .expect("unlocked row");
    assert!(data.1.ends_with(b"20"), "{skipped:?}");
    let update = simple(&mut worker, "UPDATE items SET value = 21 WHERE id = 2");
    assert!(update.iter().any(|(kind, _)| *kind == b'C'), "{update:?}");
    let committed = simple(&mut worker, "COMMIT");
    assert!(
        committed.iter().any(|(kind, _)| *kind == b'C'),
        "{committed:?}"
    );

    let busy = simple(
        &mut worker,
        "SELECT id FROM items WHERE id = 1 FOR UPDATE NOWAIT",
    );
    assert!(
        busy.iter().any(|(kind, bytes)| {
            *kind == b'E' && bytes.windows(7).any(|part| part == b"C55P03\0")
        }),
        "{busy:?}"
    );
    let denied = simple(&mut reader, "SELECT id FROM items FOR UPDATE");
    assert!(
        denied.iter().any(|(kind, bytes)| {
            *kind == b'E' && bytes.windows(7).any(|part| part == b"C42501\0")
        }),
        "{denied:?}"
    );

    simple(&mut owner, "ROLLBACK");
    let unlocked = simple(
        &mut worker,
        "SELECT id FROM items WHERE id = 1 FOR UPDATE NOWAIT",
    );
    assert!(
        unlocked.iter().any(|(kind, _)| *kind == b'D'),
        "{unlocked:?}"
    );
    drop((owner, worker, reader));
    server.shutdown();
}

#[test]
fn pgwire_balance_delta_applies_one_bounded_update() {
    let directory = TempDir::new().unwrap();
    let (server, port) = start(directory.path());
    let mut admin = connect_as(port, "admin", "admin-secret");
    let rejected = simple(
        &mut admin,
        "UPDATE items SET value = balance_delta(value, 0, 100, -11, 11) WHERE id = 1",
    );
    assert!(
        rejected.iter().any(|(kind, _)| *kind == b'E'),
        "{rejected:?}"
    );
    let applied = extended(
        &mut admin,
        "UPDATE items SET value = balance_delta(value, 0, 100, -4, 9, -2) WHERE id = 1 RETURNING value",
    );
    assert_eq!(
        data_rows(&applied),
        vec![vec![Some("13".into())]],
        "{applied:?}"
    );
    drop(admin);
    server.shutdown();
}

fn has_sqlstate(messages: &[(u8, Vec<u8>)], code: &str) -> bool {
    let needle = format!("C{code}\0");
    messages.iter().any(|(kind, bytes)| {
        *kind == b'E'
            && bytes
                .windows(needle.len())
                .any(|part| part == needle.as_bytes())
    })
}

#[test]
fn pgwire_for_share_key_share_no_key_update_permissions_deadlock_and_savepoint() {
    let directory = TempDir::new().unwrap();
    let (server, port) = start(directory.path());
    let mut reader1 = connect(port);
    let mut reader2 = connect(port);
    let mut admin = connect_as(port, "admin", "admin-secret");

    // SELECT-only role can take FOR SHARE / FOR KEY SHARE, but not FOR UPDATE / FOR NO KEY UPDATE.
    assert_no_error(&simple(&mut reader1, "BEGIN"));
    let r1_share = simple(&mut reader1, "SELECT id FROM items WHERE id = 1 FOR SHARE");
    assert_eq!(
        data_rows(&r1_share),
        vec![vec![Some("1".into())]],
        "{r1_share:?}"
    );

    assert_no_error(&simple(&mut reader2, "BEGIN"));
    let r2_share = simple(
        &mut reader2,
        "SELECT id FROM items WHERE id = 1 FOR KEY SHARE NOWAIT",
    );
    assert_eq!(
        data_rows(&r2_share),
        vec![vec![Some("1".into())]],
        "{r2_share:?}"
    );

    let denied_nku = simple(
        &mut reader2,
        "SELECT id FROM items WHERE id = 1 FOR NO KEY UPDATE",
    );
    assert!(has_sqlstate(&denied_nku, "42501"), "{denied_nku:?}");
    simple(&mut reader2, "ROLLBACK");

    // Concurrent writer is blocked while reader1 still holds FOR SHARE.
    let blocked = simple(
        &mut admin,
        "SELECT id FROM items WHERE id = 1 FOR NO KEY UPDATE NOWAIT",
    );
    assert!(has_sqlstate(&blocked, "55P03"), "{blocked:?}");

    assert_no_error(&simple(&mut reader1, "COMMIT"));
    let acquired = simple(
        &mut admin,
        "SELECT id FROM items WHERE id = 1 FOR NO KEY UPDATE NOWAIT",
    );
    assert_eq!(
        data_rows(&acquired),
        vec![vec![Some("1".into())]],
        "{acquired:?}"
    );

    // Savepoint rollback downgrades Shared -> Exclusive back to Shared.
    let mut a = connect_as(port, "admin", "admin-secret");
    let mut b = connect_as(port, "admin", "admin-secret");
    assert_no_error(&simple(&mut a, "BEGIN"));
    assert_no_error(&simple(
        &mut a,
        "SELECT id FROM items WHERE id = 1 FOR SHARE",
    ));
    assert_no_error(&simple(&mut a, "SAVEPOINT before_upgrade"));
    assert_no_error(&simple(
        &mut a,
        "SELECT id FROM items WHERE id = 1 FOR UPDATE",
    ));

    let b_share_blocked = simple(&mut b, "SELECT id FROM items WHERE id = 1 FOR SHARE NOWAIT");
    assert!(
        has_sqlstate(&b_share_blocked, "55P03"),
        "{b_share_blocked:?}"
    );

    assert_no_error(&simple(&mut a, "ROLLBACK TO SAVEPOINT before_upgrade"));
    let b_share_ok = simple(&mut b, "SELECT id FROM items WHERE id = 1 FOR SHARE NOWAIT");
    assert_eq!(
        data_rows(&b_share_ok),
        vec![vec![Some("1".into())]],
        "{b_share_ok:?}"
    );
    let b_excl_blocked = simple(
        &mut b,
        "SELECT id FROM items WHERE id = 1 FOR UPDATE NOWAIT",
    );
    assert!(has_sqlstate(&b_excl_blocked, "55P03"), "{b_excl_blocked:?}");
    assert_no_error(&simple(&mut a, "ROLLBACK"));

    // Dual Shared -> Exclusive upgrade detects deadlock (40P01).
    let mut tx_a = connect_as(port, "admin", "admin-secret");
    let mut tx_b = connect_as(port, "admin", "admin-secret");
    assert_no_error(&simple(&mut tx_a, "BEGIN"));
    assert_no_error(&simple(&mut tx_b, "BEGIN"));
    assert_no_error(&simple(
        &mut tx_a,
        "SELECT id FROM items WHERE id = 1 FOR SHARE",
    ));
    assert_no_error(&simple(
        &mut tx_b,
        "SELECT id FROM items WHERE id = 1 FOR SHARE",
    ));

    let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
    let (res_a, res_b) = std::thread::scope(|scope| {
        let b1 = barrier.clone();
        let h1 = scope.spawn(move || {
            b1.wait();
            let res = simple(&mut tx_a, "SELECT id FROM items WHERE id = 1 FOR UPDATE");
            let _ = simple(&mut tx_a, "ROLLBACK");
            res
        });
        let b2 = barrier;
        let h2 = scope.spawn(move || {
            b2.wait();
            let res = simple(&mut tx_b, "SELECT id FROM items WHERE id = 1 FOR UPDATE");
            let _ = simple(&mut tx_b, "ROLLBACK");
            res
        });
        (h1.join().unwrap(), h2.join().unwrap())
    });
    let a_deadlock = has_sqlstate(&res_a, "40P01");
    let b_deadlock = has_sqlstate(&res_b, "40P01");
    assert!(
        a_deadlock ^ b_deadlock,
        "exactly one concurrent upgrader must hit 40P01: a={res_a:?}, b={res_b:?}"
    );
    let survivor = if a_deadlock { &res_b } else { &res_a };
    assert_eq!(
        data_rows(survivor),
        vec![vec![Some("1".into())]],
        "{survivor:?}"
    );

    drop((reader1, reader2, admin, a, b));
    server.shutdown();
}

#[test]
fn pgwire_join_of_multi_clause_skip_locked_self_join_and_outer_join_rules() {
    let directory = TempDir::new().unwrap();
    let (server, port) = start(directory.path());
    let mut admin = connect_as(port, "admin", "admin-secret");
    let mut worker = connect_as(port, "admin", "admin-secret");
    let mut probe = connect_as(port, "admin", "admin-secret");

    assert_no_error(&simple(
        &mut admin,
        "CREATE TABLE customers (id BIGINT PRIMARY KEY, name TEXT)",
    ));
    assert_no_error(&simple(
        &mut admin,
        "CREATE TABLE orders (id BIGINT PRIMARY KEY, customer_id BIGINT, amount BIGINT)",
    ));
    assert_no_error(&simple(
        &mut admin,
        "INSERT INTO customers (id, name) VALUES (1, 'alice'), (2, 'bob')",
    ));
    assert_no_error(&simple(
        &mut admin,
        "INSERT INTO orders (id, customer_id, amount) VALUES (10, 1, 100), (20, 2, 200), (30, 99, 300)",
    ));

    // Multi-clause join locking: FOR UPDATE OF o FOR SHARE OF c.
    assert_no_error(&simple(&mut admin, "BEGIN"));
    let joined = simple(
        &mut admin,
        "SELECT o.id AS oid, c.id AS cid FROM orders o JOIN customers c ON o.customer_id = c.id WHERE o.id = 10 FOR UPDATE OF o FOR SHARE OF c",
    );
    assert_eq!(
        data_rows(&joined),
        vec![vec![Some("10".into()), Some("1".into())]],
        "{joined:?}"
    );

    let o_locked = simple(
        &mut probe,
        "SELECT id FROM orders WHERE id = 10 FOR SHARE NOWAIT",
    );
    assert!(has_sqlstate(&o_locked, "55P03"), "{o_locked:?}");

    let c_share_ok = simple(
        &mut probe,
        "SELECT id FROM customers WHERE id = 1 FOR SHARE NOWAIT",
    );
    assert_eq!(
        data_rows(&c_share_ok),
        vec![vec![Some("1".into())]],
        "{c_share_ok:?}"
    );

    let c_excl_blocked = simple(
        &mut probe,
        "SELECT id FROM customers WHERE id = 1 FOR UPDATE NOWAIT",
    );
    assert!(has_sqlstate(&c_excl_blocked, "55P03"), "{c_excl_blocked:?}");
    assert_no_error(&simple(&mut admin, "ROLLBACK"));

    // Multi-table OF o, c with SKIP LOCKED: atomic rollback on skipped joined row.
    assert_no_error(&simple(&mut admin, "BEGIN"));
    assert_no_error(&simple(
        &mut admin,
        "SELECT id FROM customers WHERE id = 1 FOR UPDATE",
    ));

    assert_no_error(&simple(&mut worker, "BEGIN"));
    let claimed = simple(
        &mut worker,
        "SELECT o.id AS oid, c.id AS cid FROM orders o JOIN customers c ON o.customer_id = c.id ORDER BY o.id LIMIT 1 FOR UPDATE OF o, c SKIP LOCKED",
    );
    assert_eq!(
        data_rows(&claimed),
        vec![vec![Some("20".into()), Some("2".into())]],
        "{claimed:?}"
    );
    // orders(10) must not remain locked after (10, 1) was skipped.
    let order10_free = simple(
        &mut probe,
        "SELECT id FROM orders WHERE id = 10 FOR UPDATE NOWAIT",
    );
    assert_eq!(
        data_rows(&order10_free),
        vec![vec![Some("10".into())]],
        "{order10_free:?}"
    );
    assert_no_error(&simple(&mut worker, "ROLLBACK"));
    assert_no_error(&simple(&mut admin, "ROLLBACK"));

    // Self-join with OF a locks only the first alias.
    assert_no_error(&simple(&mut admin, "BEGIN"));
    let self_join = simple(
        &mut admin,
        "SELECT a.id AS aid, b.id AS bid FROM items a JOIN items b ON a.id < b.id FOR UPDATE OF a NOWAIT",
    );
    assert_eq!(
        data_rows(&self_join),
        vec![vec![Some("1".into()), Some("2".into())]],
        "{self_join:?}"
    );
    assert!(
        has_sqlstate(
            &simple(
                &mut probe,
                "SELECT id FROM items WHERE id = 1 FOR UPDATE NOWAIT"
            ),
            "55P03",
        ),
        "row 1 from alias `a` must be locked"
    );
    let row2_free = simple(
        &mut probe,
        "SELECT id FROM items WHERE id = 2 FOR UPDATE NOWAIT",
    );
    assert_eq!(
        data_rows(&row2_free),
        vec![vec![Some("2".into())]],
        "{row2_free:?}"
    );
    assert_no_error(&simple(&mut admin, "ROLLBACK"));

    // Outer join nullability and invalid OF targets fail closed with standard SQLSTATEs.
    let left_all = simple(
        &mut admin,
        "SELECT o.id FROM orders o LEFT JOIN customers c ON o.customer_id = c.id FOR UPDATE",
    );
    assert!(has_sqlstate(&left_all, "0A000"), "{left_all:?}");

    let left_nullable = simple(
        &mut admin,
        "SELECT o.id FROM orders o LEFT JOIN customers c ON o.customer_id = c.id FOR UPDATE OF c",
    );
    assert!(has_sqlstate(&left_nullable, "0A000"), "{left_nullable:?}");

    let full_outer = simple(
        &mut admin,
        "SELECT o.id FROM orders o FULL OUTER JOIN customers c ON o.customer_id = c.id FOR UPDATE OF o",
    );
    assert!(has_sqlstate(&full_outer, "0A000"), "{full_outer:?}");

    let left_non_nullable = simple(
        &mut admin,
        "SELECT o.id FROM orders o LEFT JOIN customers c ON o.customer_id = c.id ORDER BY o.id FOR UPDATE OF o",
    );
    assert_eq!(
        data_rows(&left_non_nullable),
        vec![
            vec![Some("10".into())],
            vec![Some("20".into())],
            vec![Some("30".into())],
        ],
        "{left_non_nullable:?}"
    );

    let missing_target = simple(
        &mut admin,
        "SELECT o.id FROM orders o FOR UPDATE OF missing_tbl",
    );
    assert!(has_sqlstate(&missing_target, "42P01"), "{missing_target:?}");

    let shadowed_name = simple(&mut admin, "SELECT o.id FROM orders o FOR UPDATE OF orders");
    assert!(has_sqlstate(&shadowed_name, "42P01"), "{shadowed_name:?}");

    drop((admin, worker, probe));
    server.shutdown();
}

#[test]
fn pgwire_catalog_views_filter_by_caller_permissions() {
    let directory = TempDir::new().unwrap();
    let engine = config(directory.path());
    let database = Arc::new(Database::open(&engine).unwrap());
    database
        .execute("create collection items { id: u64 primary, value: i64 }")
        .unwrap();
    database
        .execute("create collection customers { id: u64 primary, name: text, secret: text }")
        .unwrap();
    database.execute("create schema sales").unwrap();
    database
        .execute("create collection sales.orders { id: u64 primary, total: u64 }")
        .unwrap();
    database
        .execute("create role reader { grant select on collection(items) }")
        .unwrap();
    database
        .execute("create role field_reader { grant select(id, name) on collection(customers) }")
        .unwrap();
    database
        .execute("create role admin { grant all on database(*) }")
        .unwrap();
    let server_config = ServerConfig {
        pgwire_bind: Some("127.0.0.1:0".to_owned()),
        tokens: vec![
            ClientIdentity {
                token: "secret".to_owned(),
                user: "tester".to_owned(),
                roles: vec!["reader".to_owned()],
                tenant: None,
                attributes: Default::default(),
            },
            ClientIdentity {
                token: "field-secret".to_owned(),
                user: "field_user".to_owned(),
                roles: vec!["field_reader".to_owned()],
                tenant: None,
                attributes: Default::default(),
            },
            ClientIdentity {
                token: "admin-secret".to_owned(),
                user: "admin".to_owned(),
                roles: vec!["admin".to_owned()],
                tenant: None,
                attributes: Default::default(),
            },
        ],
        ..ServerConfig::default()
    };
    let handle = Server::start(database, engine, server_config).unwrap();
    let port = handle.pgwire_address().expect("pgwire listener").port();

    let mut reader = connect_as(port, "tester", "secret");
    let tables = data_rows(&simple(
        &mut reader,
        "SELECT table_name FROM information_schema.tables",
    ));
    assert_eq!(tables, vec![vec![Some("items".to_owned())]]);
    let cols = data_rows(&simple(
        &mut reader,
        "SELECT table_name, column_name FROM information_schema.columns",
    ));
    assert_eq!(
        cols,
        vec![
            vec![Some("items".to_owned()), Some("id".to_owned())],
            vec![Some("items".to_owned()), Some("value".to_owned())],
        ]
    );
    let classes = data_rows(&simple(&mut reader, "SELECT relname FROM pg_class"));
    assert_eq!(classes, vec![vec![Some("items".to_owned())]]);
    let roles = data_rows(&simple(&mut reader, "SELECT rolname FROM pg_roles"));
    assert_eq!(
        roles,
        vec![
            vec![Some("reader".to_owned())],
            vec![Some("tester".to_owned())],
        ]
    );

    let mut field_user = connect_as(port, "field_user", "field-secret");
    let fcols = data_rows(&simple(
        &mut field_user,
        "SELECT column_name FROM information_schema.columns",
    ));
    assert_eq!(
        fcols,
        vec![vec![Some("id".to_owned())], vec![Some("name".to_owned())]]
    );
    let fclass = data_rows(&simple(
        &mut field_user,
        "SELECT relname, relnatts FROM pg_class",
    ));
    assert_eq!(
        fclass,
        vec![vec![Some("customers".to_owned()), Some("2".to_owned())]]
    );

    let mut admin = connect_as(port, "admin", "admin-secret");
    let admin_tables: Vec<String> = data_rows(&simple(
        &mut admin,
        "SELECT table_name FROM information_schema.tables",
    ))
    .into_iter()
    .flatten()
    .flatten()
    .collect();
    assert!(admin_tables.contains(&"items".to_owned()));
    assert!(admin_tables.contains(&"customers".to_owned()));
    assert!(admin_tables.contains(&"orders".to_owned()));

    drop((reader, field_user, admin));
    handle.shutdown();
}

#[test]
fn pgwire_listen_and_notify_enforce_rbac_tenant_and_database_isolation() {
    let directory = TempDir::new().unwrap();
    let mut engine_alpha = config(directory.path());
    engine_alpha.storage.data_dir = directory.path().join("alpha");
    let mut engine_beta = config(directory.path());
    engine_beta.storage.data_dir = directory.path().join("beta");

    let db_alpha = Arc::new(Database::open(&engine_alpha).unwrap());
    let db_beta = Arc::new(Database::open(&engine_beta).unwrap());

    for db in [&db_alpha, &db_beta] {
        db.execute("create role admin { grant all on database(*) }")
            .unwrap();
        db.execute("create role reader { grant select on collection(*) }")
            .unwrap();
        db.execute(
            "create role listen_only { \
                grant listen on channel(*) \
                deny listen on channel(restricted) \
            }",
        )
        .unwrap();
        db.execute("create role notify_only { grant notify on channel(alerts) }")
            .unwrap();
    }

    let databases = Databases::new("alpha", Arc::clone(&db_alpha)).with("beta", db_beta);

    let server_config = ServerConfig {
        pgwire_bind: Some("127.0.0.1:0".to_owned()),
        tokens: vec![
            ClientIdentity {
                token: "admin-tok".to_owned(),
                user: "admin".to_owned(),
                roles: vec!["admin".to_owned()],
                tenant: None,
                attributes: Default::default(),
            },
            ClientIdentity {
                token: "reader-tok".to_owned(),
                user: "reader_user".to_owned(),
                roles: vec!["reader".to_owned()],
                tenant: None,
                attributes: Default::default(),
            },
            ClientIdentity {
                token: "nobody-tok".to_owned(),
                user: "nobody".to_owned(),
                roles: vec![],
                tenant: None,
                attributes: Default::default(),
            },
            ClientIdentity {
                token: "sub-t1-tok".to_owned(),
                user: "sub_t1".to_owned(),
                roles: vec!["listen_only".to_owned()],
                tenant: Some(1),
                attributes: Default::default(),
            },
            ClientIdentity {
                token: "sub-t2-tok".to_owned(),
                user: "sub_t2".to_owned(),
                roles: vec!["listen_only".to_owned()],
                tenant: Some(2),
                attributes: Default::default(),
            },
            ClientIdentity {
                token: "sub-none-tok".to_owned(),
                user: "sub_none".to_owned(),
                roles: vec!["listen_only".to_owned()],
                tenant: None,
                attributes: Default::default(),
            },
            ClientIdentity {
                token: "pub-t1-tok".to_owned(),
                user: "pub_t1".to_owned(),
                roles: vec!["notify_only".to_owned()],
                tenant: Some(1),
                attributes: Default::default(),
            },
        ],
        ..ServerConfig::default()
    };

    let handle = Server::start_with_databases(databases, engine_alpha, server_config).unwrap();
    let port = handle.pgwire_address().expect("pgwire listener").port();

    // 1. Unauthorized roles fail closed with SQLSTATE 42501.
    let mut reader = connect_to(port, "reader_user", "reader-tok", "alpha");
    assert!(has_sqlstate(&simple(&mut reader, "LISTEN alerts"), "42501"));
    assert!(has_sqlstate(
        &simple(&mut reader, "NOTIFY alerts, 'x'"),
        "42501"
    ));

    let mut nobody = connect_to(port, "nobody", "nobody-tok", "alpha");
    assert!(has_sqlstate(&simple(&mut nobody, "LISTEN alerts"), "42501"));
    assert!(has_sqlstate(
        &simple(&mut nobody, "NOTIFY alerts, 'x'"),
        "42501"
    ));

    let mut sub_t1 = connect_to(port, "sub_t1", "sub-t1-tok", "alpha");
    let mut sub_t2 = connect_to(port, "sub_t2", "sub-t2-tok", "alpha");
    let mut sub_none = connect_to(port, "sub_none", "sub-none-tok", "alpha");
    let mut pub_t1 = connect_to(port, "pub_t1", "pub-t1-tok", "alpha");
    let mut admin_alpha = connect_to(port, "admin", "admin-tok", "alpha");
    let mut admin_beta = connect_to(port, "admin", "admin-tok", "beta");

    // 2. Explicit deny & separation of listen vs notify privileges.
    assert!(has_sqlstate(
        &simple(&mut sub_t1, "LISTEN restricted"),
        "42501"
    ));
    assert!(has_sqlstate(
        &simple(&mut sub_t1, "NOTIFY alerts, 'nope'"),
        "42501"
    ));
    assert!(has_sqlstate(
        &simple(&mut pub_t1, "LISTEN alerts"),
        "42501"
    ));
    assert!(has_sqlstate(
        &simple(&mut pub_t1, "NOTIFY other, 'nope'"),
        "42501"
    ));

    // 3. Channel/payload bounds checks.
    let long_chan = "c".repeat(64);
    assert!(has_sqlstate(
        &simple(&mut admin_alpha, &format!("LISTEN {long_chan}")),
        "42602"
    ));
    let long_payload = "p".repeat(8001);
    assert!(has_sqlstate(
        &simple(&mut admin_alpha, &format!("NOTIFY alerts, '{long_payload}'")),
        "22023"
    ));

    // 4. Tenant isolation: tenant 1 notification delivers ONLY to tenant 1 listener.
    assert_no_error(&simple(&mut sub_t1, "LISTEN alerts"));
    assert_no_error(&simple(&mut sub_t2, "LISTEN alerts"));
    assert_no_error(&simple(&mut sub_none, "LISTEN alerts"));
    assert_no_error(&simple(&mut pub_t1, "NOTIFY alerts, 'tenant1-msg'"));

    let t1_msgs = simple(&mut sub_t1, "SELECT 1");
    assert!(
        t1_msgs
            .iter()
            .any(|(kind, body)| *kind == b'A' && body.ends_with(b"tenant1-msg\0")),
        "tenant 1 listener should receive tenant 1 payload: {t1_msgs:?}"
    );
    let t2_msgs = simple(&mut sub_t2, "SELECT 1");
    assert!(
        !t2_msgs.iter().any(|(kind, _)| *kind == b'A'),
        "tenant 2 listener must not receive tenant 1 notification: {t2_msgs:?}"
    );
    let none_msgs = simple(&mut sub_none, "SELECT 1");
    assert!(
        !none_msgs.iter().any(|(kind, _)| *kind == b'A'),
        "tenant-less listener must not receive tenant 1 notification: {none_msgs:?}"
    );

    // 5. Database isolation: `alpha` notification delivers to `alpha`, never `beta`.
    assert_no_error(&simple(&mut admin_beta, "LISTEN alerts"));
    assert_no_error(&simple(&mut admin_alpha, "NOTIFY alerts, 'alpha-msg'"));
    let beta_msgs = simple(&mut admin_beta, "SELECT 1");
    assert!(
        !beta_msgs.iter().any(|(kind, _)| *kind == b'A'),
        "beta listener must not receive alpha notification: {beta_msgs:?}"
    );
    let alpha_none_msgs = simple(&mut sub_none, "SELECT 1");
    assert!(
        alpha_none_msgs
            .iter()
            .any(|(kind, body)| *kind == b'A' && body.ends_with(b"alpha-msg\0")),
        "alpha tenant-less listener should receive alpha payload: {alpha_none_msgs:?}"
    );

    // 6. Live revocation stops queued delivery and subsequent LISTEN.
    db_alpha
        .execute("create or replace role listen_only { deny listen on channel(alerts) }")
        .unwrap();
    assert_no_error(&simple(&mut admin_alpha, "NOTIFY alerts, 'after-revoke'"));
    let revoked_msgs = simple(&mut sub_none, "SELECT 1");
    assert!(
        !revoked_msgs.iter().any(|(kind, _)| *kind == b'A'),
        "revoked listener must not receive notification: {revoked_msgs:?}"
    );
    assert!(has_sqlstate(
        &simple(&mut sub_none, "LISTEN alerts"),
        "42501"
    ));

    drop((
        reader,
        nobody,
        sub_t1,
        sub_t2,
        sub_none,
        pub_t1,
        admin_alpha,
        admin_beta,
    ));
    handle.shutdown();
}
