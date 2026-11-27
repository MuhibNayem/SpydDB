//! The Rust driver against a running server.
//!
//! The address comes from `SPYDDB_ADDRESS` and the token from `SPYDDB_TOKEN`,
//! so the suite skips rather than fails on a checkout without a server. What it
//! proves is what only a server can: the frame format, the authentication, the
//! typed values in both directions, and reuse in the pool.

use std::path::PathBuf;

use spyd_core::types::datum::Value;
use spyd_rust_driver::{Client, Error, Options, Pool};

struct DropCollection {
    name: &'static str,
}

impl Drop for DropCollection {
    fn drop(&mut self) {
        if let Some(mut client) = open_silently() {
            let _ = client.execute(&format!("drop collection if exists {}", self.name), &[]);
        }
    }
}

fn address() -> Option<(String, String, String)> {
    let address = std::env::var("SPYDDB_ADDRESS").ok()?;
    let user = std::env::var("SPYDDB_USER").unwrap_or_else(|_| "bench".to_owned());
    let token = std::env::var("SPYDDB_TOKEN").unwrap_or_else(|_| "rust-token".to_owned());
    Some((address, user, token))
}

fn live_dsn() -> Option<String> {
    let (address, user, token) = address()?;
    let mut query = Vec::new();
    for (env, key) in [
        ("SPYDDB_TLS", "tls"),
        ("SPYDDB_CA", "ca"),
        ("SPYDDB_SERVER_NAME", "server_name"),
    ] {
        if let Ok(value) = std::env::var(env)
            && !value.is_empty()
        {
            query.push(format!("{key}={value}"));
        }
    }
    let mut dsn = format!("spyddb://{user}:{token}@{address}/{user}");
    if !query.is_empty() {
        dsn.push('?');
        dsn.push_str(&query.join("&"));
    }
    Some(dsn)
}

fn open_silently() -> Option<Client> {
    let dsn = live_dsn()?;
    Client::connect(&dsn).ok()
}

fn open() -> Option<Client> {
    let dsn = match live_dsn() {
        Some(found) => found,
        None => {
            println!("SKIP: SPYDDB_ADDRESS is not set");
            return None;
        }
    };
    Some(Client::connect(&dsn).expect("a server that accepts the token"))
}

#[test]
fn a_connection_answers_a_ping() {
    let Some(mut client) = open() else { return };
    client.ping().expect("the server is alive");
}

#[test]
fn a_row_keeps_the_types_the_engine_reported() {
    let Some(mut client) = open() else { return };
    let _cleanup = DropCollection { name: "rust_probe" };
    client
        .execute("drop collection if exists rust_probe", &[])
        .unwrap();
    client
        .execute(
            "create collection rust_probe { id: u64 primary, name: text, score: f64, ok: bool, at: timestamp }",
            &[],
        )
        .unwrap();
    let affected = client
        .execute(
            r#"rust_probe | insert [{ id: 18446744073709551000, name: "one", score: 1.5, ok: true, at: "2026-01-02T03:04:05Z" }]"#,
            &[],
        )
        .unwrap();
    assert_eq!(affected, 1, "the insert wrote one row");

    let rows = client
        .query("rust_probe | pick id, name, score, ok, at", &[])
        .unwrap();
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    // A u64 above MaxInt64 must survive, which is the whole reason the value is
    // not converted through an i64.
    assert_eq!(
        row[0],
        Value::U64(18_446_744_073_709_551_000),
        "the large u64 survived"
    );
    assert_eq!(row[1], Value::Text("one".into()));
    assert_eq!(row[2], Value::F64(1.5));
    assert_eq!(row[3], Value::Bool(true));
    // The timestamp is microseconds since the epoch.
    match row[4] {
        Value::Timestamp(micros) => {
            let at = chrono::DateTime::from_timestamp_micros(micros).expect("a time");
            assert_eq!(
                at.format("%Y-%m-%dT%H:%M:%S").to_string(),
                "2026-01-02T03:04:05"
            );
        }
        ref other => panic!("at = {other:?}, want a timestamp"),
    }
}

#[test]
fn a_bound_parameter_selects_a_row() {
    let Some(mut client) = open() else { return };
    let _cleanup = DropCollection {
        name: "rust_params",
    };
    client
        .execute("drop collection if exists rust_params", &[])
        .unwrap();
    client
        .execute(
            "create collection rust_params { id: u64 primary, label: text }",
            &[],
        )
        .unwrap();
    for (id, label) in [(1u64, "one"), (2, "two"), (3, "three")] {
        client
            .execute(
                "rust_params | insert [{ id: $1, label: $2 }]",
                &[Value::U64(id), Value::Text(label.into())],
            )
            .unwrap();
    }
    let rows = client
        .query(
            "rust_params | where id == $1 | pick label",
            &[Value::U64(2)],
        )
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], Value::Text("two".into()));
}

#[test]
fn a_null_is_null_and_not_the_empty_string() {
    let Some(mut client) = open() else { return };
    let _cleanup = DropCollection { name: "rust_nulls" };
    client
        .execute("drop collection if exists rust_nulls", &[])
        .unwrap();
    client
        .execute(
            "create collection rust_nulls { id: u64 primary, note: text }",
            &[],
        )
        .unwrap();
    client
        .execute("rust_nulls | insert [{ id: 1, note: null }]", &[])
        .unwrap();
    let rows = client.query("rust_nulls | pick note", &[]).unwrap();
    assert_eq!(rows[0][0], Value::Null, "the null survived the round trip");
}

#[test]
fn a_failure_is_a_query_error_rather_than_a_result() {
    let Some(mut client) = open() else { return };
    let error = client
        .query("select absent from nowhere", &[])
        .expect_err("a statement over a missing collection answers an error");
    assert!(
        matches!(error, spyd_rust_driver::Error::Query(_)),
        "a statement failure is a query error: {error}"
    );
    assert!(!error.to_string().is_empty());
}

#[test]
fn a_pool_reuses_one_connection_for_a_serial_workload() {
    let Some(dsn) = live_dsn() else {
        println!("SKIP: SPYDDB_ADDRESS is not set");
        return;
    };
    let pool = Pool::new(&dsn, 4, 4).unwrap();
    for _ in 0..10 {
        pool.query("system | stats catalog", &[]).unwrap();
    }
    // Ten calls, one handshake: a pool that opened a connection per call would
    // report ten.
    assert_eq!(
        pool.open(),
        1,
        "the pool opened {} connections",
        pool.open()
    );
    assert_eq!(pool.idle(), 1, "the connection went back to the pool");
}

#[test]
fn a_connection_string_is_read_the_way_it_is_written() {
    let options = Options::parse("spyddb://bench:secret@10.0.0.1:6000/bench").unwrap();
    assert_eq!(options.host, "10.0.0.1");
    assert_eq!(options.port, 6000);
    assert_eq!(options.user.as_deref(), Some("bench"));
    assert_eq!(options.password.as_deref(), Some("secret"));
    assert_eq!(options.database.as_deref(), Some("bench"));

    // A token with no user is a token, and an omitted port is the default.
    let token_only = Options::parse("spyddb://abc123@127.0.0.1/bench").unwrap();
    assert_eq!(token_only.user, None);
    assert_eq!(token_only.password.as_deref(), Some("abc123"));
    assert_eq!(token_only.port, 5433);

    // A password holding an `@` still parses: the split is at the last one.
    let at = Options::parse("spyddb://bench:pa@ss@127.0.0.1:1/db").unwrap();
    assert_eq!(at.password.as_deref(), Some("pa@ss"));

    // TLS query parameters preserve paths containing slashes and set defaults.
    let tls = Options::parse(
        "spyddb://app:tok@127.0.0.1:5433/app?tls=true&ca=/etc/ssl/ca.crt&server_name=localhost",
    )
    .unwrap();
    assert!(tls.tls);
    assert_eq!(tls.database.as_deref(), Some("app"));
    assert_eq!(tls.ca_cert, Some(PathBuf::from("/etc/ssl/ca.crt")));
    assert_eq!(tls.server_name.as_deref(), Some("localhost"));

    // Specifying a CA without a database path does not treat the CA path as a database.
    let ca_only = Options::parse("spyddb://tok@127.0.0.1:5433?ca=%2Ftmp%2Fca.crt").unwrap();
    assert!(ca_only.tls);
    assert_eq!(ca_only.database, None);
    assert_eq!(ca_only.ca_cert, Some(PathBuf::from("/tmp/ca.crt")));

    assert!(matches!(
        Options::parse("spyddb://tok@127.0.0.1:5433?tls=maybe"),
        Err(Error::Protocol(_))
    ));
    assert!(matches!(
        Options::parse("spyddb://tok@127.0.0.1:5433?bogus=1"),
        Err(Error::Protocol(_))
    ));
    assert!(matches!(
        Options::parse("spyddb://tok@127.0.0.1:5433?tls=false&ca=/tmp/ca.crt"),
        Err(Error::Protocol(_))
    ));
}

#[test]
fn missing_ca_certificate_fails_closed() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("does-not-exist.crt");
    // Start a local listener so TCP connect succeeds and CA loading fails closed.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let options = Options {
        port: listener.local_addr().unwrap().port(),
        password: Some("tok".to_owned()),
        tls: true,
        ca_cert: Some(missing),
        ..Default::default()
    };
    let error = Client::open(options)
        .err()
        .expect("missing CA must fail closed");
    assert!(
        matches!(error, Error::Protocol(_)),
        "unexpected error: {error}"
    );
}

#[test]
fn prepared_statements_reuse_and_invalidate_after_ddl() {
    let Some(mut client) = open() else { return };
    let _cleanup = DropCollection { name: "rust_prep" };
    client
        .execute("drop collection if exists rust_prep", &[])
        .unwrap();
    client
        .execute(
            "create collection rust_prep { id: u64 primary, label: text }",
            &[],
        )
        .unwrap();
    client
        .execute(
            "rust_prep | insert [{ id: 1, label: $1 }, { id: 2, label: $2 }]",
            &[Value::Text("alpha".into()), Value::Text("beta".into())],
        )
        .unwrap();

    let prep = client
        .prepare("rust_prep | where id == $1 | pick id, label")
        .unwrap();
    assert!(prep.read_only);
    assert_eq!(prep.columns.len(), 2);

    let rows = client.query_prepared(prep.id, &[Value::U64(2)]).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], Value::U64(2));
    assert_eq!(rows[0][1], Value::Text("beta".into()));

    // DDL mutating `rust_prep` invalidates existing prepared statements touching it.
    client
        .execute("alter collection rust_prep { add note: text }", &[])
        .unwrap();
    let invalidated = client.query_prepared(prep.id, &[Value::U64(2)]);
    assert!(
        invalidated.is_err(),
        "stale prepared handle must fail after DDL"
    );

    let refreshed = client
        .prepare("rust_prep | where id == $1 | pick id, label")
        .unwrap();
    let refreshed_rows = client
        .query_prepared(refreshed.id, &[Value::U64(1)])
        .unwrap();
    assert_eq!(refreshed_rows[0][1], Value::Text("alpha".into()));
    assert!(client.close_prepared(refreshed.id).unwrap());
}

#[test]
fn transactions_commit_and_rollback() {
    let Some(mut client) = open() else { return };
    let _cleanup = DropCollection { name: "rust_tx" };
    client
        .execute("drop collection if exists rust_tx", &[])
        .unwrap();
    client
        .execute(
            "create collection rust_tx { id: u64 primary, val: i64 }",
            &[],
        )
        .unwrap();

    client.begin().unwrap();
    client
        .execute("rust_tx | insert [{ id: 1, val: 10 }]", &[])
        .unwrap();
    client.rollback().unwrap();
    assert_eq!(client.query("rust_tx | pick id", &[]).unwrap().len(), 0);

    client.begin().unwrap();
    client
        .execute("rust_tx | insert [{ id: 2, val: 20 }]", &[])
        .unwrap();
    client.commit().unwrap();
    let rows = client.query("rust_tx | pick id, val", &[]).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0], Value::U64(2));
    assert_eq!(rows[0][1], Value::I64(20));
}
