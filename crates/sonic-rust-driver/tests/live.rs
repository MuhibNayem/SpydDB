//! The Rust driver against a running server.
//!
//! The address comes from `SONICDB_ADDRESS` and the token from `SONICDB_TOKEN`,
//! so the suite skips rather than fails on a checkout without a server. What it
//! proves is what only a server can: the frame format, the authentication, the
//! typed values in both directions, and reuse in the pool.

use sonic_core::types::datum::Value;
use sonic_rust_driver::{Client, Options, Pool};

fn address() -> Option<(String, String)> {
    let address = std::env::var("SONICDB_ADDRESS").ok()?;
    let token = std::env::var("SONICDB_TOKEN").unwrap_or_else(|_| "rust-token".to_owned());
    Some((address, token))
}

fn open() -> Option<Client> {
    let (address, token) = match address() {
        Some(found) => found,
        None => {
            println!("SKIP: SONICDB_ADDRESS is not set");
            return None;
        }
    };
    Some(
        Client::connect(&format!("sonicdb://bench:{token}@{address}/bench"))
            .expect("a server that accepts the token"),
    )
}

#[test]
fn a_connection_answers_a_ping() {
    let Some(mut client) = open() else { return };
    client.ping().expect("the server is alive");
}

#[test]
fn a_row_keeps_the_types_the_engine_reported() {
    let Some(mut client) = open() else { return };
    client.execute("drop collection if exists rust_probe", &[]).unwrap();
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
            assert_eq!(at.format("%Y-%m-%dT%H:%M:%S").to_string(), "2026-01-02T03:04:05");
        }
        ref other => panic!("at = {other:?}, want a timestamp"),
    }
}

#[test]
fn a_bound_parameter_selects_a_row() {
    let Some(mut client) = open() else { return };
    client.execute("drop collection if exists rust_params", &[]).unwrap();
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
    client.execute("drop collection if exists rust_nulls", &[]).unwrap();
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
        matches!(error, sonic_rust_driver::Error::Query(_)),
        "a statement failure is a query error: {error}"
    );
    assert!(!error.to_string().is_empty());
}

#[test]
fn a_pool_reuses_one_connection_for_a_serial_workload() {
    let Some((address, token)) = address() else {
        println!("SKIP: SONICDB_ADDRESS is not set");
        return;
    };
    let pool = Pool::new(&format!("sonicdb://bench:{token}@{address}/bench"), 4, 4).unwrap();
    for _ in 0..10 {
        pool.query("system | stats catalog", &[]).unwrap();
    }
    // Ten calls, one handshake: a pool that opened a connection per call would
    // report ten.
    assert_eq!(pool.open(), 1, "the pool opened {} connections", pool.open());
    assert_eq!(pool.idle(), 1, "the connection went back to the pool");
}

#[test]
fn a_connection_string_is_read_the_way_it_is_written() {
    let options = Options::parse("sonicdb://bench:secret@10.0.0.1:6000/bench").unwrap();
    assert_eq!(options.host, "10.0.0.1");
    assert_eq!(options.port, 6000);
    assert_eq!(options.user.as_deref(), Some("bench"));
    assert_eq!(options.password.as_deref(), Some("secret"));
    assert_eq!(options.database.as_deref(), Some("bench"));

    // A token with no user is a token, and an omitted port is the default.
    let token_only = Options::parse("sonicdb://abc123@127.0.0.1/bench").unwrap();
    assert_eq!(token_only.user, None);
    assert_eq!(token_only.password.as_deref(), Some("abc123"));
    assert_eq!(token_only.port, 5433);

    // A password holding an `@` still parses: the split is at the last one.
    let at = Options::parse("sonicdb://bench:pa@ss@127.0.0.1:1/db").unwrap();
    assert_eq!(at.password.as_deref(), Some("pa@ss"));
}
