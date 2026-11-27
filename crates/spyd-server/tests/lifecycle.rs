//! Suspending an idle database, waking it, and refusing over-quota work.
//!
//! These tests drive the lifecycle directly rather than through a listener,
//! because what they check is the guarantee: a suspended database's rows are
//! the rows that were acknowledged before it was closed, and a wake answers them
//! without a client doing anything but retrying.

use std::sync::Arc;
use std::time::Duration;

use spyd_core::config::SpydConfig;
use spyd_query::Database;
use spyd_server::lifecycle::{Lifecycle, LifecycleConfig, LifecycleState};
use tempfile::TempDir;

fn config(directory: &std::path::Path) -> SpydConfig {
    let mut config = SpydConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config
}

fn open(directory: &std::path::Path) -> Arc<Database> {
    Arc::new(Database::open(&config(directory)).unwrap())
}

#[test]
fn a_suspended_database_keeps_every_acknowledged_row() {
    // The guarantee: a suspend needs no quiesce protocol, because a commit is in
    // the write-ahead log before it returns. A close and a reopen must answer
    // the same rows — that is what makes the suspend safe rather than a loss.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    database
        .execute("create collection orders { id: u64 primary, amount: i64 }")
        .unwrap();
    for id in 1..=50u64 {
        database
            .execute(&format!(
                "orders | insert {{ id: {id}, amount: {} }}",
                id * 10
            ))
            .unwrap();
    }
    assert_eq!(count(&database), 50);

    let lifecycle = Lifecycle::new(
        "orders",
        Arc::clone(&database),
        LifecycleConfig {
            idle_suspend: LifecycleConfig::immediately(),
            sweep_every: Duration::from_millis(1),
            suspend_default: true,
        },
    );
    // The shortest period, so the database is idle the moment its statement
    // finished, which makes the test deterministic.
    assert_eq!(lifecycle.state(), LifecycleState::Awake);
    assert!(
        lifecycle.suspend_if_idle(),
        "an idle database was not suspended"
    );
    assert_eq!(lifecycle.state(), LifecycleState::Suspended);
    assert!(lifecycle.database().is_none(), "the handle was released");
    let (suspends, wakes) = lifecycle.counters();
    assert_eq!((suspends, wakes), (1, 0));

    // Drop the caller's own handle, so the reopen is from the log rather than
    // from a database still in memory.
    drop(database);
    let woken = lifecycle
        .wake(|| Database::open(&config(directory.path())))
        .unwrap()
        .expect("a wake answers the database");
    assert_eq!(lifecycle.state(), LifecycleState::Awake);
    assert_eq!(count(&woken), 50, "the wake lost rows");
    // The values are the ones written, not just the count.
    let rows = woken
        .execute("orders | sort id | take 1 | pick id, amount")
        .unwrap()
        .rows;
    assert_eq!(rows[0][0], spyd_core::types::datum::Value::U64(1));
    assert_eq!(rows[0][1], spyd_core::types::datum::Value::I64(10));
    let (suspends, wakes) = lifecycle.counters();
    assert_eq!((suspends, wakes), (1, 1));
}

#[test]
fn a_statement_holding_the_database_open_stops_a_suspend() {
    // The race the guard exists for: a suspend that closed a database with a
    // statement running would fail that statement. The count is taken before
    // the handle, so the suspend declines.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let lifecycle = Lifecycle::new(
        "busy",
        database,
        LifecycleConfig {
            idle_suspend: LifecycleConfig::immediately(),
            sweep_every: Duration::from_millis(1),
            suspend_default: true,
        },
    );
    assert_eq!(lifecycle.live_queries(), 0);
    let guard = lifecycle.enter();
    assert_eq!(lifecycle.live_queries(), 1);
    assert!(
        !lifecycle.suspend_if_idle(),
        "a database with a running statement was suspended"
    );
    assert_eq!(lifecycle.state(), LifecycleState::Awake);
    drop(guard);
    // The guard's drop records the use, so the database is idle from now.
    assert_eq!(lifecycle.live_queries(), 0);
    assert!(
        lifecycle.suspend_if_idle(),
        "it was not suspended after the guard dropped"
    );
}

#[test]
fn suspending_is_off_when_the_period_is_zero_and_never_requested() {
    let directory = TempDir::new().unwrap();
    let lifecycle = Lifecycle::new("pinned", open(directory.path()), LifecycleConfig::default());
    assert!(
        !lifecycle.suspend_if_idle(),
        "a disabled lifecycle suspended"
    );
    assert_eq!(lifecycle.state(), LifecycleState::Awake);
    assert_eq!(lifecycle.counters(), (0, 0));
}

#[test]
fn a_wake_opens_the_database_once_when_two_requests_race() {
    // Two requests that wake at the same moment must not both open the store,
    // which would have two writers on one log. The wake holds the lock, so the
    // second sees the database the first opened.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    lifecycle_with_rows(&database);
    let lifecycle = Arc::new(Lifecycle::new(
        "raced",
        database,
        LifecycleConfig {
            idle_suspend: LifecycleConfig::immediately(),
            sweep_every: Duration::from_millis(1),
            suspend_default: true,
        },
    ));
    assert!(lifecycle.suspend_if_idle());

    let mut handles = Vec::new();
    for _ in 0..4 {
        let lifecycle = Arc::clone(&lifecycle);
        let path = directory.path().to_path_buf();
        handles.push(std::thread::spawn(move || {
            let woken = lifecycle
                .wake(|| Database::open(&config(&path)))
                .unwrap()
                .expect("a wake answers the database");
            Arc::as_ptr(&woken) as usize
        }));
    }
    let addresses: Vec<usize> = handles
        .into_iter()
        .map(|handle| handle.join().unwrap())
        .collect();
    // Every caller got the same handle, so one database was opened.
    assert!(
        addresses.windows(2).all(|pair| pair[0] == pair[1]),
        "the wake opened more than one database: {addresses:?}"
    );
    let (_, wakes) = lifecycle.counters();
    assert_eq!(wakes, 1, "the counters say {wakes} wakes");
    assert_eq!(count(&lifecycle.database().unwrap()), 7);
}

fn lifecycle_with_rows(database: &Database) {
    database
        .execute("create collection rows { id: u64 primary }")
        .unwrap();
    for id in 1..=7u64 {
        database
            .execute(&format!("rows | insert {{ id: {id} }}"))
            .unwrap();
    }
}

fn count(database: &Database) -> u64 {
    match database
        .execute("orders | count")
        .or_else(|_| database.execute("rows | count"))
    {
        Ok(result) => match result.rows[0][0] {
            spyd_core::types::datum::Value::U64(value) => value,
            ref other => panic!("not a count: {other:?}"),
        },
        Err(error) => panic!("{error}"),
    }
}

#[test]
fn a_suspended_database_wakes_when_the_registry_is_asked_for_it() {
    // The end-to-end shape: a registry with a factory, a database suspended
    // through it, and a request that names it. The request must answer the rows
    // that were committed before the suspend, without the caller doing anything
    // but asking.
    use spyd_server::Databases;

    let root = TempDir::new().unwrap();
    let engine = config(root.path());
    let mut registry = Databases::new(
        "primary".to_owned(),
        Arc::new(Database::open(&engine).unwrap()),
    )
    .with_factory(root.path().join("databases"), engine.clone());
    registry.enable_lifecycle(LifecycleConfig {
        idle_suspend: LifecycleConfig::immediately(),
        sweep_every: Duration::from_millis(1),
        suspend_default: true,
    });
    // A database the factory opens, with a row in it.
    // A directory the factory names must exist for a request to open it, which
    // is what distinguishes a database from a typo.
    std::fs::create_dir_all(root.path().join("databases").join("shop")).unwrap();
    let database = registry.database_for("shop").expect("a database opens");
    database
        .execute("create collection items { id: u64 primary, name: text }")
        .unwrap();
    database
        .execute("items | insert { id: 1, name: \"one\" }")
        .unwrap();
    // A caller's handle keeps the store open, so it must be dropped before the
    // database can be suspended. This is the real contract: the engine's file
    // lock is held while any handle exists.
    drop(database);
    let lifecycle = registry.lifecycle("shop").expect("the lifecycle exists");
    assert_eq!(lifecycle.state(), LifecycleState::Awake);

    // Every database that has been idle is suspended, the default included
    // because this configuration says so.
    let mut suspended = registry.suspend_idle();
    suspended.sort();
    assert_eq!(suspended, vec!["primary".to_owned(), "shop".to_owned()]);
    assert_eq!(lifecycle.state(), LifecycleState::Suspended);

    // A request names the database again, which wakes it.
    let woken = match registry.database_for("shop") {
        Some(database) => database,
        None => panic!("a request did not wake `shop`"),
    };
    assert_eq!(lifecycle.state(), LifecycleState::Awake);
    let rows = woken.execute("items | pick id, name").unwrap().rows;
    assert_eq!(rows.len(), 1, "the wake lost the committed row");
    assert_eq!(
        rows[0][1],
        spyd_core::types::datum::Value::Text("one".into())
    );
    let (suspends, wakes) = lifecycle.counters();
    assert_eq!((suspends, wakes), (1, 1));
}

#[test]
fn the_capacity_endpoint_reports_what_a_scaler_decides_from() {
    // A deployment that grows by running more processes needs to know what one
    // of them is doing: how many connections are in flight against the limit,
    // and how many databases the lifecycle has parked. A scrape is a time
    // series; this is three numbers now.
    let root = TempDir::new().unwrap();
    let engine = config(root.path());
    let mut configuration = spyd_server::ServerConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        metrics_bind: Some("127.0.0.1:0".to_owned()),
        ..spyd_server::ServerConfig::default()
    };
    configuration.tokens = vec![spyd_server::ClientIdentity {
        token: "capacity-token".to_owned(),
        user: "bench".to_owned(),
        roles: vec!["admin".to_owned()],
        tenant: None,
        attributes: Default::default(),
    }];
    configuration.idle_suspend_millis = 1;
    configuration.idle_sweep_millis = 1;
    let handle = spyd_server::Server::start(
        Arc::new(Database::open(&engine).unwrap()),
        engine,
        configuration,
    )
    .unwrap();
    let address = handle.metrics_address().expect("the ops endpoint is bound");
    let report = std::net::TcpStream::connect(address)
        .and_then(|mut stream| {
            use std::io::{Read, Write};
            stream.write_all(b"GET /capacity HTTP/1.1\r\nHost: localhost\r\n\r\n")?;
            let mut body = String::new();
            stream.read_to_string(&mut body)?;
            Ok(body)
        })
        .expect("the endpoint answers");
    assert!(report.contains("200 OK"), "{report}");
    for key in [
        "in_flight=",
        "limit=",
        "utilisation=",
        "databases=",
        "suspended=",
    ] {
        assert!(report.contains(key), "the report has no `{key}`: {report}");
    }
    // A limit the deployment set is reported, not zero.
    assert!(!report.contains("limit=0"), "{report}");
    handle.shutdown();
}
