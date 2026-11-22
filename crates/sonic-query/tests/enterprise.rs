//! Enterprise-shaped tests: a realistic tenant workload, a bounded concurrent
//! load, and a real process crash.
//!
//! The load and crash tests are deterministic in what they assert, while the
//! crash point itself is chosen by the operating system. Every hard limit is
//! bounded so a failure is reported instead of hanging the suite.

use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use sonic_core::config::{SonicConfig, WalDurability};
use sonic_core::types::datum::Value;
use sonic_query::security::Session;
use sonic_query::{Database, Limits, QueryResult};
use tempfile::TempDir;

const CHILD_DIRECTORY: &str = "SONIC_ENTERPRISE_CHILD_DIRECTORY";
const SALE_CHILD_DIRECTORY: &str = "SONIC_ENTERPRISE_SALE_CHILD_DIRECTORY";
const ACKNOWLEDGED: &str = "acknowledged ";

fn config(directory: &Path, durability: WalDurability) -> SonicConfig {
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.wal.durability = durability;
    config.memtable.max_size_bytes = 256 * 1024;
    config.buffer_pool.pool_size_pages = 128;
    config
}

fn open(directory: &Path) -> Database {
    Database::open(&config(directory, WalDurability::Async)).unwrap()
}

fn run(database: &Database, source: &str) -> QueryResult {
    database
        .execute(source)
        .unwrap_or_else(|error| panic!("{error}\nin: {source}"))
}

fn run_as(database: &Database, session: &Session, source: &str) -> QueryResult {
    database
        .execute_as(session, source)
        .unwrap_or_else(|error| panic!("{error}\nin: {source}"))
}

fn count(result: &QueryResult) -> u64 {
    match result.rows.first().and_then(|row| row.first()) {
        Some(Value::U64(value)) => *value,
        Some(Value::I64(value)) => *value as u64,
        other => panic!("the count returned {other:?}"),
    }
}

fn decimal(value: &str) -> Value {
    let (whole, fraction) = value.split_once('.').unwrap_or((value, ""));
    let scale = fraction.len() as u8;
    let digits = format!("{whole}{fraction}");
    Value::Decimal {
        mantissa: digits.parse().unwrap(),
        scale,
    }
}

fn tenant_session(tenant: u64, roles: &[&str]) -> Session {
    Session::new(format!("tenant-{tenant}"), roles.iter().copied()).with_tenant(tenant)
}

#[test]
fn a_multi_tenant_saas_workload_stays_isolated_and_survives_reopen() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection tenants { id: u64 primary, name: string(80) not_null }",
    );
    run(
        &database,
        "create collection users {
            id: u64 primary,
            tenant: u64 not_null,
            email: string(160) unique not_null,
            name: string(80) not_null,
            active: bool default true,
            index by_tenant on tenant
        }",
    );
    run(
        &database,
        "create collection orders {
            id: u64 primary,
            tenant: u64 not_null,
            user: u64 not_null,
            amount: decimal(12, 2) not_null,
            status: string(20) not_null,
            index by_tenant on tenant,
            index by_user on user
        }",
    );
    run(
        &database,
        "create collection events {
            id: u64 primary,
            tenant: u64 not_null,
            kind: string(32) not_null,
            value: i64 not_null,
            index by_tenant on tenant
        }",
    );

    run(
        &database,
        r#"tenants | insert [
            { id: 1, name: "Acme" },
            { id: 2, name: "Globex" }
        ]"#,
    );
    run(
        &database,
        r#"users | insert [
            { id: 1, tenant: 1, email: "ann@acme.test", name: "Ann" },
            { id: 2, tenant: 1, email: "ben@acme.test", name: "Ben" },
            { id: 3, tenant: 1, email: "cat@acme.test", name: "Cat", active: false },
            { id: 4, tenant: 2, email: "dan@globex.test", name: "Dan" },
            { id: 5, tenant: 2, email: "eve@globex.test", name: "Eve" },
            { id: 6, tenant: 2, email: "fay@globex.test", name: "Fay" }
        ]"#,
    );
    run(
        &database,
        r#"orders | insert [
            { id: 10, tenant: 1, user: 1, amount: 10.50, status: "paid" },
            { id: 11, tenant: 1, user: 2, amount: 20.25, status: "paid" },
            { id: 12, tenant: 1, user: 1, amount: 5.00, status: "open" },
            { id: 20, tenant: 2, user: 4, amount: 99.99, status: "paid" },
            { id: 21, tenant: 2, user: 5, amount: 1.00, status: "open" }
        ]"#,
    );
    run(
        &database,
        r#"events | insert [
            { id: 100, tenant: 1, kind: "login", value: 1 },
            { id: 101, tenant: 1, kind: "login", value: 1 },
            { id: 102, tenant: 1, kind: "order", value: 10 },
            { id: 200, tenant: 2, kind: "login", value: 1 },
            { id: 201, tenant: 2, kind: "order", value: 99 }
        ]"#,
    );

    run(
        &database,
        "create role reader { grant select on collection(users, orders, events, tenants) }",
    );
    run(
        &database,
        "create role writer {
            grant select on collection(users, orders, events, tenants)
            grant insert, update, delete on collection(users, orders, events)
        }",
    );
    run(
        &database,
        "policy tenant_users on users { filter: session.tenant == row.tenant }",
    );
    run(
        &database,
        "policy tenant_orders on orders { filter: session.tenant == row.tenant }",
    );
    run(
        &database,
        "policy tenant_events on events { filter: session.tenant == row.tenant }",
    );

    let acme = tenant_session(1, &["reader"]);
    let globex = tenant_session(2, &["reader"]);

    assert_eq!(count(&run_as(&database, &acme, "users | count")), 3);
    assert_eq!(count(&run_as(&database, &globex, "users | count")), 3);
    assert_eq!(count(&run_as(&database, &acme, "orders | count")), 3);
    assert_eq!(count(&run_as(&database, &globex, "orders | count")), 2);

    // A join cannot widen a policy: both relations are filtered independently.
    let joined = run_as(
        &database,
        &acme,
        "orders | join users on user == id | where users.tenant == 2 | count",
    );
    assert_eq!(count(&joined), 0);

    // A user predicate cannot reveal the other tenant through an empty result
    // that is not empty for the administrator.
    assert_eq!(
        count(&run_as(
            &database,
            &acme,
            "orders | where tenant == 2 | count"
        )),
        0
    );
    assert_eq!(
        count(&run(&database, "orders | where tenant == 2 | count")),
        2
    );

    // Window and scalar subquery results are computed only from visible rows.
    let running = run_as(
        &database,
        &acme,
        "orders | window sum(amount) over (partition by tenant sort by id \
            rows between unbounded preceding and current row) as running \
         | sort id | pick id, running",
    );
    assert_eq!(
        running.rows,
        vec![
            vec![Value::U64(10), decimal("10.50")],
            vec![Value::U64(11), decimal("30.75")],
            vec![Value::U64(12), decimal("35.75")],
        ]
    );
    let scalar = run_as(
        &database,
        &acme,
        "users | pick name, (orders | where user == 1 | count) as n | sort name",
    );
    assert_eq!(
        scalar.rows,
        vec![
            vec![Value::String(Arc::from("Ann")), Value::U64(2)],
            vec![Value::String(Arc::from("Ben")), Value::U64(2)],
            vec![Value::String(Arc::from("Cat")), Value::U64(2)],
        ],
        "the scalar subquery is uncorrelated but must still see only tenant 1 rows"
    );

    // A writer of tenant 1 cannot update or delete tenant 2's row, even when
    // it names the primary key directly.
    let acme_writer = tenant_session(1, &["writer"]);
    let hidden_update = run_as(
        &database,
        &acme_writer,
        "orders | get id=20 | set { status: \"fraud\" }",
    );
    assert_eq!(hidden_update.affected, 0);
    let own_update = run_as(
        &database,
        &acme_writer,
        "orders | get id=12 | set { status: \"paid\" }",
    );
    assert_eq!(own_update.affected, 1);
    assert_eq!(
        count(&run_as(
            &database,
            &acme,
            "orders | where status == \"paid\" | count"
        )),
        3
    );
    assert_eq!(
        count(&run_as(
            &database,
            &globex,
            "orders | where status == \"paid\" | count"
        )),
        1
    );

    // The policy is a check on the new row too: an insert or update cannot
    // move a row into another tenant.
    let hidden_insert = database.execute_as(
        &acme_writer,
        "orders | insert { id: 30, tenant: 2, user: 4, amount: 1.00, status: \"open\" }",
    );
    assert!(
        hidden_insert.is_err(),
        "the policy allowed a cross-tenant insert"
    );
    let move_row = database.execute_as(&acme_writer, "orders | get id=12 | set { tenant: 2 }");
    assert!(move_row.is_err(), "the policy allowed a tenant change");
    let own_insert = database
        .execute_as(
            &acme_writer,
            "orders | insert { id: 13, tenant: 1, user: 1, amount: 2.00, status: \"open\" }",
        )
        .unwrap();
    assert_eq!(own_insert.affected, 1);

    let audit = std::fs::read_to_string(directory.path().join("audit.log")).unwrap();
    assert!(audit.contains("tenant-1"), "{audit}");
    assert!(audit.contains("started"), "{audit}");
    assert!(audit.contains("ok"), "{audit}");

    drop(database);
    let reopened = open(directory.path());
    assert_eq!(count(&run_as(&reopened, &acme, "users | count")), 3);
    assert_eq!(count(&run_as(&reopened, &globex, "orders | count")), 2);
    assert_eq!(
        count(&run_as(
            &reopened,
            &acme,
            "orders | where status == \"paid\" | count"
        )),
        3
    );
}

#[test]
fn a_deadline_cancels_a_query_without_corrupting_the_store() {
    let directory = TempDir::new().unwrap();
    {
        let database = open(directory.path());
        run(
            &database,
            "create collection deadline { id: u64 primary, value: i64 }",
        );
        run(
            &database,
            "deadline | insert [{ id: 1, value: 1 }, { id: 2, value: 2 }]",
        );
    }
    let limits = Limits {
        max_query_time: Some(Duration::from_nanos(1)),
        ..Limits::default()
    };
    let timed =
        Database::open_with(&config(directory.path(), WalDurability::Async), limits).unwrap();
    let error = timed
        .execute("deadline | where id > 0 | count")
        .expect_err("a deadline of one nanosecond must cancel the scan");
    assert!(error.to_string().contains("cancelled"), "{error}");
    drop(timed);

    let normal = open(directory.path());
    assert_eq!(count(&run(&normal, "deadline | count")), 2);
}

#[test]
fn a_live_backup_restores_a_consistent_tenant_snapshot() {
    let source = TempDir::new().unwrap();
    let destination = TempDir::new().unwrap();
    {
        let database = open(source.path());
        run(
            &database,
            "create collection accounts { id: u64 primary, tenant: u64, balance: i64 }",
        );
        run(
            &database,
            "accounts | insert [{ id: 1, tenant: 1, balance: 10 }, { id: 2, tenant: 2, balance: 20 }]",
        );
        database.backup_to(destination.path()).unwrap();
        // The snapshot must not include a row written after it.
        run(
            &database,
            "accounts | insert { id: 3, tenant: 1, balance: 30 }",
        );
    }

    let restored = Database::open(&config(destination.path(), WalDurability::Async)).unwrap();
    assert_eq!(
        run(&restored, "accounts | sort id | pick id").rows,
        vec![vec![Value::U64(1)], vec![Value::U64(2)]]
    );
    assert_eq!(count(&run(&restored, "accounts | count")), 2);
}

#[test]
fn a_backup_taken_beside_writers_never_exposes_half_a_statement() {
    let source = TempDir::new().unwrap();
    let database = Arc::new(open(source.path()));
    run(
        &database,
        "create collection arena { id: u64 primary, left: i64, right: i64 }",
    );
    let writers = 4u64;
    let rows = 50u64;
    let mut destinations = Vec::new();
    for _ in 0..4 {
        destinations.push(TempDir::new().unwrap());
    }

    std::thread::scope(|scope| {
        for worker in 0..writers {
            let database = Arc::clone(&database);
            scope.spawn(move || {
                for index in 0..rows {
                    let id = worker * rows + index + 1;
                    database
                        .execute(&format!(
                            "arena | insert {{ id: {id}, left: {id}, right: {} }}",
                            -(id as i64)
                        ))
                        .unwrap();
                }
            });
        }
        for destination in &destinations {
            database.backup_to(destination.path()).unwrap();
        }
    });

    assert_eq!(count(&run(&database, "arena | count")), writers * rows);
    for destination in destinations {
        let restored = Database::open(&config(destination.path(), WalDurability::Async)).unwrap();
        let broken = count(&run(&restored, "arena | where left + right != 0 | count"));
        assert_eq!(broken, 0, "a backup held half of an atomic write");
        assert!(count(&run(&restored, "arena | count")) <= writers * rows);
    }
}

#[test]
fn a_bounded_concurrent_load_keeps_every_row_visible() {
    let directory = TempDir::new().unwrap();
    let database = Arc::new(open(directory.path()));
    run(
        &database,
        "create collection load { id: u64 primary, worker: u64, value: i64 }",
    );
    run(
        &database,
        "create role load_reader { grant select on collection(load) }",
    );
    run(
        &database,
        "create role load_writer {
            grant select on collection(load)
            grant insert on collection(load)
        }",
    );
    let reader = Session::new("reader", ["load_reader"]);
    let writers = 4u64;
    let rows_per_writer = 100u64;
    let started = Instant::now();

    std::thread::scope(|scope| {
        for worker in 0..writers {
            let database = Arc::clone(&database);
            let reader = reader.clone();
            scope.spawn(move || {
                let writer = Session::new(format!("writer-{worker}"), ["load_writer"]);
                for index in 0..rows_per_writer {
                    let id = worker * rows_per_writer + index + 1;
                    let result = database.execute_as(
                        &writer,
                        &format!("load | insert {{ id: {id}, worker: {worker}, value: {index} }}"),
                    );
                    result.unwrap_or_else(|error| {
                        panic!("writer {worker} failed at row {id}: {error}")
                    });
                }
                // Readers run beside the writer, never against a half-visible
                // row, and always with a bounded query.
                for _ in 0..20 {
                    let result = database
                        .execute_as(&reader, "load | where id > 0 | count")
                        .unwrap();
                    assert!(count(&result) <= writers * rows_per_writer);
                }
            });
        }
    });

    assert_eq!(
        run(&database, "load | count").rows,
        vec![vec![Value::U64(writers * rows_per_writer)]]
    );
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(120),
        "the bounded load took {elapsed:?}"
    );
}

fn error(database: &Database, source: &str) -> String {
    database
        .execute(source)
        .err()
        .unwrap_or_else(|| panic!("expected an error from: {source}"))
        .to_string()
}

#[test]
fn extreme_boundary_values_and_refusals_leave_a_clean_store() {
    let directory = TempDir::new().unwrap();
    let backup = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection edge {
            id: u64 primary,
            n: i64,
            small: u8,
            flag: bool,
            text: string(80),
            doc: json,
            amount: decimal(10, 2),
            code: string(20) unique,
            required: string(20) not_null
        }",
    );
    let text = "x".repeat(80);
    run(
        &database,
        &format!(
            r#"edge | insert [
                {{ id: 0, n: -9223372036854775808, small: 255, flag: true, text: "{text}", doc: {{ a: 1 }}, amount: 99999999.99, code: "zero", required: "edge" }},
                {{ id: 9007199254740993, n: 9223372036854775807, small: 0, flag: null, text: "", doc: null, amount: 0.00, code: "max", required: "edge" }}
            ]"#
        ),
    );
    assert_eq!(count(&run(&database, "edge | count")), 2);
    assert!(matches!(
        run(&database, "edge | where id == 0 | pick doc").rows[0][0],
        Value::Json(_)
    ));

    // Every refusal must leave the two committed rows untouched.
    let too_long = "x".repeat(81);
    let refused = [
        r#"edge | insert { id: 0, n: 1, small: 1, flag: true, text: "", doc: null, amount: 1.00, code: "new", required: "x" }"#.to_owned(),
        r#"edge | insert { id: 3, n: 1, small: 1, flag: true, text: "", doc: null, amount: 1.00, code: "zero", required: "x" }"#.to_owned(),
        r#"edge | insert { id: 4, n: 1, small: 256, flag: true, text: "", doc: null, amount: 1.00, code: "small", required: "x" }"#.to_owned(),
        r#"edge | insert { id: 5, n: 1, small: 1, flag: true, text: "", doc: null, amount: 100000000.00, code: "large", required: "x" }"#.to_owned(),
        r#"edge | insert { id: 6, n: 1, small: 1, flag: true, text: "", doc: null, amount: 1.00, code: "null", required: null }"#.to_owned(),
        format!(r#"edge | insert {{ id: 7, n: 1, small: 1, flag: true, text: "{too_long}", doc: null, amount: 1.00, code: "long", required: "x" }}"#),
    ];
    for source in &refused {
        let _ = error(&database, source);
    }
    let parameter = database.execute_with(
        "edge | where n == $1 | count",
        &[Value::Text("not a number".into())],
    );
    assert!(parameter.is_err());
    assert!(error(&database, "edge | where missing == 1").contains("missing"));
    assert_eq!(count(&run(&database, "edge | count")), 2);

    run(
        &database,
        "create role edge_reader { grant select on collection(edge) }",
    );
    run(&database, "policy hide_zero on edge { deny where id == 0 }");
    let reader = Session::new("edge-reader", ["edge_reader"]);
    assert_eq!(count(&run_as(&database, &reader, "edge | count")), 1);
    assert_eq!(count(&run(&database, "edge | count")), 2);

    database.backup_to(backup.path()).unwrap();
    run(
        &database,
        "edge | insert { id: 8, n: 8, small: 8, flag: false, text: \"after\", doc: null, amount: 8.00, code: \"after\", required: \"x\" }",
    );
    let restored = Database::open(&config(backup.path(), WalDurability::Async)).unwrap();
    assert_eq!(count(&run(&restored, "edge | count")), 2);
    assert_eq!(count(&run_as(&restored, &reader, "edge | count")), 1);

    assert_eq!(
        count(&run(
            &database,
            "edge | where id == 123456789 | window sum(n) over (sort by id) as s | count"
        )),
        0
    );
    assert_eq!(
        run(
            &database,
            "edge | where id == 123456789 | agg count(*) as n"
        )
        .rows,
        vec![vec![Value::U64(0)]]
    );
}

#[test]
fn a_flash_sale_never_oversells_under_hot_key_contention() {
    let directory = TempDir::new().unwrap();
    let database = Arc::new(open(directory.path()));
    run(
        &database,
        "create collection sale {
            id: u64 primary,
            tenant: u64 not_null,
            stock: i64 not_null,
            sold: i64 not_null
        }",
    );
    run(
        &database,
        "sale | insert { id: 1, tenant: 1, stock: 100, sold: 0 }",
    );
    run(
        &database,
        "create role buyer {
            grant select on collection(sale)
            grant update on collection(sale)
        }",
    );
    run(
        &database,
        "policy sale_tenant on sale { filter: session.tenant == row.tenant }",
    );

    let buyers = 200u64;
    let successes = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let started = Instant::now();
    std::thread::scope(|scope| {
        for buyer in 0..buyers {
            let database = Arc::clone(&database);
            let successes = Arc::clone(&successes);
            scope.spawn(move || {
                let session = Session::new(format!("buyer-{buyer}"), ["buyer"]).with_tenant(1);
                let result = database
                    .execute_as(
                        &session,
                        "sale | where id == 1 and stock > 0 \
                         | set { stock: stock - 1, sold: sold + 1 }",
                    )
                    .unwrap();
                if result.affected == 1 {
                    successes.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            });
        }
    });
    let state = run(&database, "sale | pick stock, sold").rows.remove(0);
    assert_eq!(state, vec![Value::I64(0), Value::I64(100)]);
    assert_eq!(
        successes.load(std::sync::atomic::Ordering::Relaxed),
        100,
        "exactly the available stock may be sold"
    );
    assert!(
        started.elapsed() < Duration::from_secs(120),
        "the flash sale took {:?}",
        started.elapsed()
    );
}

#[test]
fn duplicate_purchase_retries_create_exactly_one_order_per_buyer() {
    let directory = TempDir::new().unwrap();
    let database = Arc::new(open(directory.path()));
    run(
        &database,
        "create collection orders {
            id: u64 primary,
            tenant: u64 not_null,
            buyer: u64 not_null,
            sku: u64 not_null,
            unique index one_per_buyer on buyer
        }",
    );
    run(
        &database,
        "create role shopper {
            grant select on collection(orders)
            grant insert on collection(orders)
        }",
    );
    run(
        &database,
        "policy order_tenant on orders { filter: session.tenant == row.tenant }",
    );

    let buyers = 64u64;
    let attempts = 4u64;
    let started = Instant::now();
    std::thread::scope(|scope| {
        for buyer in 0..buyers {
            for attempt in 0..attempts {
                let database = Arc::clone(&database);
                scope.spawn(move || {
                    let session = Session::new(format!("shopper-{buyer}-{attempt}"), ["shopper"])
                        .with_tenant(1);
                    let id = buyer * attempts + attempt + 1;
                    let _ = database.execute_as(
                        &session,
                        &format!(
                            "orders | insert {{ id: {id}, tenant: 1, buyer: {buyer}, sku: 7 }}"
                        ),
                    );
                });
            }
        }
    });
    assert_eq!(count(&run(&database, "orders | count")), buyers);
    assert_eq!(
        count(&run(&database, "orders | agg count(distinct buyer)")),
        buyers
    );
    assert!(
        started.elapsed() < Duration::from_secs(120),
        "the duplicate-purchase race took {:?}",
        started.elapsed()
    );
}

#[test]
fn a_festival_spike_stays_isolated_between_tenants() {
    let directory = TempDir::new().unwrap();
    let database = Arc::new(open(directory.path()));
    run(
        &database,
        "create collection events {
            id: u64 primary,
            tenant: u64 not_null,
            kind: string(20) not_null,
            value: i64 not_null
        }",
    );
    run(
        &database,
        "create role event_reader { grant select on collection(events) }",
    );
    run(
        &database,
        "create role event_writer {
            grant select on collection(events)
            grant insert on collection(events)
        }",
    );
    run(
        &database,
        "policy event_tenant on events { filter: session.tenant == row.tenant }",
    );

    let per_tenant = 150u64;
    std::thread::scope(|scope| {
        for tenant in 1..=2u64 {
            let writer_db = Arc::clone(&database);
            scope.spawn(move || {
                let writer = Session::new(format!("writer-{tenant}"), ["event_writer"])
                    .with_tenant(tenant);
                for index in 0..per_tenant {
                    let id = tenant * 10_000 + index;
                    writer_db
                        .execute_as(
                            &writer,
                            &format!(
                                "events | insert {{ id: {id}, tenant: {tenant}, kind: \"checkout\", value: 1 }}"
                            ),
                        )
                        .unwrap();
                }
            });
            let reader_db = Arc::clone(&database);
            scope.spawn(move || {
                let reader =
                    Session::new(format!("reader-{tenant}"), ["event_reader"]).with_tenant(tenant);
                for _ in 0..100 {
                    let result = reader_db
                        .execute_as(&reader, "events | where kind == \"checkout\" | count")
                        .unwrap();
                    assert!(count(&result) <= per_tenant);
                }
            });
        }
    });

    let tenant_one = tenant_session(1, &["event_reader"]);
    let tenant_two = tenant_session(2, &["event_reader"]);
    assert_eq!(
        count(&run_as(&database, &tenant_one, "events | count")),
        per_tenant
    );
    assert_eq!(
        count(&run_as(&database, &tenant_two, "events | count")),
        per_tenant
    );
    let totals = run_as(
        &database,
        &tenant_one,
        "events | agg count(*) as orders, sum(value) as total",
    );
    assert_eq!(
        totals.rows,
        vec![vec![Value::U64(per_tenant), Value::I64(per_tenant as i64)]]
    );
    let windowed = run_as(
        &database,
        &tenant_one,
        "events | window sum(value) over (partition by tenant sort by id) as running \
         | where id == 10000 | pick running",
    );
    assert_eq!(windowed.rows, vec![vec![Value::I64(1)]]);
}

fn run_sale_crash_child(directory: &Path) -> ! {
    let database = Database::open(&config(directory, WalDurability::Sync)).unwrap();
    database
        .execute(
            "create collection sale_crash {
                id: u64 primary,
                stock: i64 not_null,
                sold: i64 not_null
            }",
        )
        .unwrap();
    database
        .execute("sale_crash | insert { id: 1, stock: 10000, sold: 0 }")
        .unwrap();
    let mut output = std::io::stdout().lock();
    for _ in 0u64.. {
        database
            .execute(
                "sale_crash | where id == 1 and stock > 0 \
                 | set { stock: stock - 1, sold: sold + 1 }",
            )
            .unwrap();
        writeln!(output, "{ACKNOWLEDGED}sale").unwrap();
        output.flush().unwrap();
    }
    unreachable!("the sale child writes until it is killed")
}

#[test]
fn a_killed_flash_sale_process_keeps_the_stock_invariant() {
    if let Some(directory) = std::env::var_os(SALE_CHILD_DIRECTORY) {
        run_sale_crash_child(Path::new(&directory));
    }

    let directory = TempDir::new().unwrap();
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "a_killed_flash_sale_process_keeps_the_stock_invariant",
            "--exact",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(SALE_CHILD_DIRECTORY, directory.path())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let mut acknowledged = 0u64;
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(2) {
        match lines.next() {
            Some(Ok(line)) => {
                if line.starts_with(ACKNOWLEDGED) {
                    acknowledged += 1;
                }
            }
            _ => break,
        }
    }
    child.kill().unwrap();
    for line in lines.map_while(Result::ok) {
        if line.starts_with(ACKNOWLEDGED) {
            acknowledged += 1;
        }
    }
    child.wait().unwrap();
    assert!(
        acknowledged > 0,
        "the sale child did not acknowledge an update"
    );

    let database = Database::open(&config(directory.path(), WalDurability::Sync)).unwrap();
    let state = run(&database, "sale_crash | get id=1 | pick stock, sold").rows;
    assert_eq!(state.len(), 1, "the sale row disappeared");
    let (stock, sold) = match &state[0][..] {
        [Value::I64(stock), Value::I64(sold)] => (*stock, *sold),
        other => panic!("the sale row has an unexpected shape: {other:?}"),
    };
    assert!(stock >= 0, "the crash sold stock below zero: {stock}");
    assert_eq!(
        stock + sold,
        10_000,
        "the crash lost or invented stock: stock={stock}, sold={sold}"
    );
}

/// A deliberately heavier soak, kept out of the default suite so a normal
/// `cargo test` stays bounded. Run it with:
/// `cargo test -p sonic-query --test enterprise -- --ignored --test-threads=1`.
#[test]
#[ignore = "heavy soak; run explicitly"]
fn a_heavy_soak_keeps_every_row_visible() {
    let directory = TempDir::new().unwrap();
    let database = Arc::new(open(directory.path()));
    run(
        &database,
        "create collection soak { id: u64 primary, worker: u64, value: i64 }",
    );
    let workers = 8u64;
    let rows = 500u64;
    let started = Instant::now();
    std::thread::scope(|scope| {
        for worker in 0..workers {
            let database = Arc::clone(&database);
            scope.spawn(move || {
                for index in 0..rows {
                    let id = worker * rows + index + 1;
                    database
                        .execute(&format!(
                            "soak | insert {{ id: {id}, worker: {worker}, value: {index} }}"
                        ))
                        .unwrap_or_else(|error| panic!("writer {worker} at {id}: {error}"));
                }
            });
        }
        for _ in 0..16 {
            let database = Arc::clone(&database);
            scope.spawn(move || {
                for _ in 0..100 {
                    let result = database.execute("soak | where id > 0 | count").unwrap();
                    assert!(count(&result) <= workers * rows);
                }
            });
        }
    });
    assert_eq!(count(&run(&database, "soak | count")), workers * rows);
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(300),
        "the soak took {elapsed:?}"
    );
}

/// The child writes one row and reports it only after `execute` returned.
fn run_crash_child(directory: &Path) -> ! {
    let database = Database::open(&config(directory, WalDurability::Sync)).unwrap();
    database
        .execute("create collection crash { id: u64 primary, payload: string(80) }")
        .unwrap();
    let mut output = std::io::stdout().lock();
    for id in 1u64.. {
        database
            .execute(&format!(
                "crash | insert {{ id: {id}, payload: \"row-{id}\" }}"
            ))
            .unwrap();
        writeln!(output, "{ACKNOWLEDGED}{id}").unwrap();
        output.flush().unwrap();
    }
    unreachable!("the child writes until it is killed")
}

#[test]
fn a_killed_query_process_keeps_every_acknowledged_row() {
    if let Some(directory) = std::env::var_os(CHILD_DIRECTORY) {
        run_crash_child(Path::new(&directory));
    }

    let directory = TempDir::new().unwrap();
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "a_killed_query_process_keeps_every_acknowledged_row",
            "--exact",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(CHILD_DIRECTORY, directory.path())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let mut child = child;
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let mut acknowledged = 0u64;
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(2) {
        match lines.next() {
            Some(Ok(line)) => {
                if let Some(index) = line.strip_prefix(ACKNOWLEDGED) {
                    acknowledged = index.trim().parse().unwrap();
                }
            }
            _ => break,
        }
    }
    child.kill().unwrap();
    for line in lines.map_while(Result::ok) {
        if let Some(index) = line.strip_prefix(ACKNOWLEDGED)
            && let Ok(index) = index.trim().parse()
        {
            acknowledged = index;
        }
    }
    child.wait().unwrap();
    assert!(acknowledged > 0, "the child did not acknowledge a row");

    let database = Database::open(&config(directory.path(), WalDurability::Sync)).unwrap();
    let recovered = count(&run(&database, "crash | where id > 0 | count"));
    assert!(
        recovered >= acknowledged,
        "the recovered store has {recovered} rows but {acknowledged} were acknowledged"
    );
    for id in 1..=acknowledged {
        let result = run(&database, &format!("crash | get id={id} | pick id"));
        assert_eq!(
            result.rows,
            vec![vec![Value::U64(id)]],
            "the acknowledged row {id} is missing"
        );
    }
}

#[test]
fn a_mask_replaces_a_field_before_the_user_predicate_and_projection() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection masked_people { id: u64 primary, email: string(64) }",
    );
    run(
        &database,
        r#"masked_people | insert [{ id: 1, email: "alice@example.com" }, { id: 2, email: "bob@example.com" }]"#,
    );
    run(
        &database,
        "create role mask_reader { grant select on collection(masked_people) }",
    );
    run(
        &database,
        r#"policy email_mask on masked_people { mask email: "<redacted>" }"#,
    );
    let reader = Session::new("mask-reader", ["mask_reader"]);
    let rows = run_as(
        &database,
        &reader,
        "masked_people | sort id | pick id, email",
    );
    assert_eq!(
        rows.rows,
        vec![
            vec![Value::U64(1), Value::Text("<redacted>".into())],
            vec![Value::U64(2), Value::Text("<redacted>".into())],
        ]
    );
    assert!(
        run_as(
            &database,
            &reader,
            r#"masked_people | where email == "alice@example.com" | pick id"#
        )
        .rows
        .is_empty(),
        "a user predicate must not see through the mask"
    );
}

#[test]
fn a_columnar_segment_keeps_policies_and_masks_exact() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection secure_events {
            id: u64 primary,
            tenant: u64 not_null,
            secret: string(64),
            value: i64,
            store column for (id, tenant, secret, value)
        }",
    );
    run(
        &database,
        r#"secure_events | insert [
            { id: 1, tenant: 1, secret: "alpha", value: 10 },
            { id: 2, tenant: 2, secret: "beta", value: 20 },
            { id: 3, tenant: 1, secret: "gamma", value: 30 }
        ]"#,
    );
    run(
        &database,
        "create role secure_reader { grant select on collection(secure_events) }",
    );
    run(
        &database,
        "policy secure_tenant on secure_events { filter: session.tenant == row.tenant }",
    );
    run(
        &database,
        r#"policy secure_mask on secure_events { mask secret: "hidden" }"#,
    );
    let tenant = tenant_session(1, &["secure_reader"]);
    assert_eq!(
        run_as(
            &database,
            &tenant,
            "secure_events | sort id | pick id, tenant, secret, value"
        )
        .rows,
        vec![
            vec![
                Value::U64(1),
                Value::U64(1),
                Value::Text("hidden".into()),
                Value::I64(10),
            ],
            vec![
                Value::U64(3),
                Value::U64(1),
                Value::Text("hidden".into()),
                Value::I64(30),
            ],
        ]
    );
    assert_eq!(
        run_as(
            &database,
            &tenant,
            "secure_events | where secret == \"hidden\" | count"
        )
        .rows,
        vec![vec![Value::U64(2)]]
    );
    assert_eq!(
        run_as(
            &database,
            &tenant,
            "secure_events | where tenant == 2 | count"
        )
        .rows,
        vec![vec![Value::U64(0)]]
    );
    assert_eq!(
        run_as(
            &database,
            &tenant,
            "secure_events | agg count() as n, sum(value) as total"
        )
        .rows,
        vec![vec![Value::U64(2), Value::I64(40)]]
    );
}

#[test]
fn a_mask_targets_only_the_named_roles() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection role_masked { id: u64 primary, secret: string(40) }",
    );
    run(
        &database,
        r#"role_masked | insert { id: 1, secret: "classified" }"#,
    );
    run(
        &database,
        "create role mask_viewer { grant select on collection(role_masked) }",
    );
    run(
        &database,
        "create role mask_admin { grant select on collection(role_masked) }",
    );
    run(
        &database,
        r#"policy role_mask_policy on role_masked {
            mask secret: "hidden" for role("mask_viewer")
        }"#,
    );
    let viewer = Session::new("viewer", ["mask_viewer"]);
    let admin = Session::new("admin", ["mask_admin"]);
    assert_eq!(
        run_as(&database, &viewer, "role_masked | pick secret").rows,
        vec![vec![Value::Text(std::sync::Arc::from("hidden"))]]
    );
    assert_eq!(
        run_as(&database, &admin, "role_masked | pick secret").rows,
        vec![vec![Value::String(std::sync::Arc::from("classified"))]]
    );
}

#[test]
fn field_select_grants_narrow_reads_and_respect_denies() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection field_people { id: u64 primary, email: string(64), name: string(64) }",
    );
    run(
        &database,
        r#"field_people | insert [
            { id: 1, email: "alice@example.com", name: "Alice" },
            { id: 2, email: "bob@example.com", name: "Bob" }
        ]"#,
    );
    run(
        &database,
        "create role field_reader { grant select(email) on collection(field_people) }",
    );
    run(
        &database,
        "create role field_both {
            grant select on collection(field_people)
            grant insert on collection(field_people)
            grant update on collection(field_people)
            deny select(name) on collection(field_people)
            deny insert(name) on collection(field_people)
            deny update(name) on collection(field_people)
        }",
    );
    run(
        &database,
        "create role field_writer {
            grant insert(id), insert(email) on collection(field_people)
        }",
    );
    run(
        &database,
        "create role field_updater {
            grant select(id), select(email) on collection(field_people)
            grant update(email) on collection(field_people)
        }",
    );
    run(
        &database,
        "create role field_none { grant insert on collection(field_people) }",
    );
    let reader = Session::new("field-reader", ["field_reader"]);
    let both = Session::new("field-both", ["field_both"]);
    let writer = Session::new("field-writer", ["field_writer"]);
    let updater = Session::new("field-updater", ["field_updater"]);
    let none = Session::new("field-none", ["field_none"]);

    assert_eq!(
        run_as(&database, &reader, "field_people | pick email").rows,
        vec![
            vec![Value::String(std::sync::Arc::from("alice@example.com"))],
            vec![Value::String(std::sync::Arc::from("bob@example.com"))],
        ]
    );
    assert_eq!(
        run_as(
            &database,
            &reader,
            r#"field_people | where email == "alice@example.com" | pick email"#,
        )
        .rows,
        vec![vec![Value::String(std::sync::Arc::from(
            "alice@example.com"
        ))]]
    );
    assert_eq!(
        count(&run_as(&database, &reader, "field_people | count")),
        2
    );
    let denied = database
        .execute_as(&reader, "field_people | pick id")
        .expect_err("an ungranted field must not be read");
    assert!(denied.to_string().contains("select"), "{denied}");
    let denied = database
        .execute_as(
            &reader,
            "field_people | where name == \"Alice\" | pick email",
        )
        .expect_err("an ungranted field must not be referenced");
    assert!(denied.to_string().contains("select"), "{denied}");

    assert_eq!(
        run_as(&database, &both, "field_people | pick id").rows,
        vec![vec![Value::U64(1)], vec![Value::U64(2)]]
    );
    let denied = database
        .execute_as(&both, "field_people | pick name")
        .expect_err("a field deny must override a collection grant");
    assert!(denied.to_string().contains("select"), "{denied}");
    let denied = database
        .execute_as(
            &both,
            r#"field_people | where id == 1 | set { email: "new@example.com" } | returning name"#,
        )
        .expect_err("returning must not read a denied field");
    assert!(denied.to_string().contains("select"), "{denied}");

    run_as(
        &database,
        &writer,
        r#"field_people | insert { id: 3, email: "carol@example.com" }"#,
    );
    let denied = database
        .execute_as(
            &writer,
            r#"field_people | insert { id: 4, email: "dave@example.com", name: "Dave" }"#,
        )
        .expect_err("an ungranted insert field must be refused");
    assert!(denied.to_string().contains("insert"), "{denied}");
    let denied = database
        .execute_as(
            &writer,
            r#"field_people | upsert on id { id: 3, email: "carol2@example.com" }"#,
        )
        .expect_err("an upsert needs update privileges for the fields it updates");
    assert!(denied.to_string().contains("update"), "{denied}");
    run_as(
        &database,
        &updater,
        r#"field_people | where id == 1 | set { email: "alice2@example.com" }"#,
    );
    let denied = database
        .execute_as(
            &updater,
            r#"field_people | where id == 1 | set { name: "Alicia" }"#,
        )
        .expect_err("an ungranted update field must be refused");
    assert!(denied.to_string().contains("update"), "{denied}");
    let denied = database
        .execute_as(
            &updater,
            r#"field_people | where name == "Alice" | set { email: "a@example.com" }"#,
        )
        .expect_err("an update predicate must not read an ungranted field");
    assert!(denied.to_string().contains("select"), "{denied}");
    let denied = database
        .execute_as(
            &updater,
            r#"field_people | where id == 1 | set { email: name }"#,
        )
        .expect_err("an assignment expression must not read an ungranted field");
    assert!(denied.to_string().contains("select"), "{denied}");
    let denied = database
        .execute_as(
            &both,
            r#"field_people | insert { id: 5, email: "eve@example.com", name: "Eve" }"#,
        )
        .expect_err("an insert field deny must override a collection grant");
    assert!(denied.to_string().contains("insert"), "{denied}");
    let denied = database
        .execute_as(
            &both,
            r#"field_people | where id == 1 | set { name: "Alicia" }"#,
        )
        .expect_err("an update field deny must override a collection grant");
    assert!(denied.to_string().contains("update"), "{denied}");
    assert!(
        database.execute_as(&none, "field_people | count").is_err(),
        "a role without select must not count a collection"
    );

    drop(database);
    let database = open(directory.path());
    let reader = Session::new("field-reader", ["field_reader"]);
    assert_eq!(
        run_as(&database, &reader, "field_people | sort id | pick email").rows,
        vec![
            vec![Value::String(std::sync::Arc::from("alice2@example.com"))],
            vec![Value::String(std::sync::Arc::from("bob@example.com"))],
            vec![Value::String(std::sync::Arc::from("carol@example.com"))],
        ]
    );
}

#[test]
fn a_returning_write_does_not_see_through_a_mask() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection returning_masked { id: u64 primary, email: string(64) }",
    );
    run(
        &database,
        r#"returning_masked | insert { id: 1, email: "alice@example.com" }"#,
    );
    run(
        &database,
        "create role returning_writer { \
         grant select on collection(returning_masked) \
         grant insert on collection(returning_masked) \
         grant update on collection(returning_masked) }",
    );
    run(
        &database,
        r#"policy returning_mask on returning_masked { mask email: "<redacted>" }"#,
    );
    let writer = Session::new("writer", ["returning_writer"]);
    let returned = run_as(
        &database,
        &writer,
        r#"returning_masked | insert { id: 2, email: "bob@example.com" } | returning id, email"#,
    );
    assert_eq!(
        returned.rows,
        vec![vec![
            Value::U64(2),
            Value::Text(std::sync::Arc::from("<redacted>"))
        ]]
    );
    let updated = run_as(
        &database,
        &writer,
        r#"returning_masked | where id == 2 | set { email: "bob@example.com" } | returning email"#,
    );
    assert_eq!(
        updated.rows,
        vec![vec![Value::Text(std::sync::Arc::from("<redacted>"))]]
    );
}
