//! The ordered index scan, checked against a full sort.
//!
//! An ordered index scan answers a top-k query by reading the index in its own
//! order and stopping, instead of scanning the whole collection and keeping a
//! bounded heap. Every test here is differential: it runs the query through
//! the ordered plan and through a plan that cannot use it, and requires the
//! two answers to be identical, row for row and in order.

use std::path::Path;

use sonic_core::config::{SonicConfig, WalDurability};
use sonic_core::types::datum::Value;
use sonic_query::{Database, Limits};
use tempfile::TempDir;

fn config(directory: &Path) -> SonicConfig {
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.wal.durability = WalDurability::Async;
    config.memtable.max_size_bytes = 4 * 1024 * 1024;
    config.buffer_pool.pool_size_pages = 2048;
    config
}

fn open(directory: &Path) -> Database {
    Database::open_with(
        &config(directory),
        Limits {
            max_query_memory: 64 * 1024 * 1024,
            ..Limits::default()
        },
    )
    .unwrap()
}

fn run(database: &Database, source: &str) -> sonic_query::QueryResult {
    database
        .execute(source)
        .unwrap_or_else(|error| panic!("{error}\nin: {source}"))
}

/// Insert `rows` rows with a deterministic value pattern, in batches so one
/// statement stays under the query size limit.
fn fill(database: &Database, rows: u64) {
    const BATCH: u64 = 2_000;
    let mut start = 0u64;
    while start < rows {
        let end = (start + BATCH).min(rows);
        let mut source = String::from("events | insert [");
        for id in start..end {
            if id != start {
                source.push_str(", ");
            }
            source.push_str(&format!(
                "{{ id: {id}, amount: {}, tier: {}, label: \"e{id}\" }}",
                (id as i64 * 37) % 1000,
                id % 7
            ));
        }
        source.push(']');
        run(database, &source);
        start = end;
    }
}

fn schema(database: &Database, index: &str) {
    run(
        database,
        &format!(
            "create collection events {{ id: u64 primary, amount: i64, tier: u64, \
             label: string(20), {index} }}"
        ),
    );
}

/// The plan text of a statement, one line per row.
fn plan(database: &Database, source: &str) -> String {
    let result = run(database, &format!("explain {source}"));
    result
        .rows
        .iter()
        .map(|row| match &row[0] {
            Value::Text(text) | Value::String(text) => text.to_string(),
            other => format!("{other:?}"),
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// The rows of `source`, and the same rows from a plan that must not use the
/// ordered scan because the sort has a key the index cannot order.
fn differential(database: &Database, ordered: &str, fallback: &str) {
    let fast = run(database, ordered);
    let slow = run(database, fallback);
    assert_eq!(
        fast.columns.iter().map(|c| &c.name).collect::<Vec<_>>(),
        slow.columns.iter().map(|c| &c.name).collect::<Vec<_>>()
    );
    assert_eq!(
        fast.rows, slow.rows,
        "the ordered plan disagreed for: {ordered}"
    );
}

#[test]
fn a_descending_index_answers_a_top_k_without_a_sort() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    schema(&database, "index by_amount on amount desc");
    fill(&database, 5_000);

    let source = "events | sort amount desc | take 20 | pick id, amount";
    let plan = plan(&database, source);
    assert!(
        plan.contains("ordered index"),
        "the plan did not use the ordered scan:\n{plan}"
    );

    // The answer must be the true top 20 by amount, descending.
    let result = run(&database, source);
    let amounts: Vec<i64> = result
        .column("amount")
        .unwrap()
        .into_iter()
        .map(|value| match value {
            Value::I64(value) => value,
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(amounts.len(), 20);
    assert!(
        amounts.windows(2).all(|pair| pair[0] >= pair[1]),
        "not descending: {amounts:?}"
    );
    assert_eq!(amounts[0], 999, "the largest amount is 999");
}

#[test]
fn the_ordered_scan_agrees_with_a_plan_that_cannot_use_it() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    schema(&database, "index by_amount on amount desc");
    fill(&database, 5_000);
    // A second sort key the index does not hold forces the bounded heap while
    // still asking for the same first `amount` ordering, so the two plans
    // must agree on the rows.
    differential(
        &database,
        "events | sort amount desc | take 50 | pick id, amount",
        "events | sort amount desc, id | take 50 | pick id, amount",
    );
}

#[test]
fn an_ascending_index_answers_an_ascending_top_k() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    schema(&database, "index by_tier on tier");
    fill(&database, 5_000);
    let source = "events | sort tier | take 100 | pick id, tier";
    let plan = plan(&database, source);
    assert!(plan.contains("ordered index"), "unexpected plan:\n{plan}");
    differential(
        &database,
        source,
        "events | sort tier, id | take 100 | pick id, tier",
    );
}

#[test]
fn an_ascending_index_is_not_used_for_a_descending_top_k() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    // The index stores `tier` ascending and the query asks for it descending.
    // The store has no reverse cursor, so the plan keeps the bounded heap and
    // the answer is correct. A caller that wants the index read declares a
    // descending index instead, which `a_descending_index_answers_a_top_k`
    // proves.
    schema(&database, "index by_tier on tier");
    fill(&database, 5_000);
    let source = "events | sort tier desc | take 30 | pick id, tier";
    let plan = plan(&database, source);
    assert!(
        !plan.contains("ordered index"),
        "an ascending index must not pretend to serve a descending sort:\n{plan}"
    );
    differential(
        &database,
        source,
        "events | sort tier desc, id | take 30 | pick id, tier",
    );
}

#[test]
fn a_skip_over_an_ordered_scan_still_agrees() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    schema(&database, "index by_amount on amount desc");
    fill(&database, 3_000);
    differential(
        &database,
        "events | sort amount desc | skip 10 | take 20 | pick id, amount",
        "events | sort amount desc, id | skip 10 | take 20 | pick id, amount",
    );
}

#[test]
fn an_ordered_scan_does_not_return_a_row_twice() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    schema(&database, "index by_amount on amount desc");
    fill(&database, 2_000);
    let result = run(&database, "events | sort amount desc | take 2000 | pick id");
    let ids: Vec<u64> = result
        .column("id")
        .unwrap()
        .into_iter()
        .map(|value| match value {
            Value::U64(value) => value,
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(ids.len(), 2_000, "the scan dropped or repeated rows");
    let mut sorted = ids.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(sorted.len(), 2_000, "a row came back twice");
}

#[test]
fn an_ordered_scan_with_a_filter_finds_enough_rows() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    schema(&database, "index by_amount on amount desc");
    fill(&database, 5_000);
    // The filter rejects most rows, so the scan must read further than `take`
    // to find them; a scan that stopped after five index entries would return
    // too few.
    let source = "events | where tier == 3 | sort amount desc | take 5 | pick id, amount";
    let result = run(&database, source);
    assert_eq!(result.rows.len(), 5);
    let plan = plan(&database, source);
    assert!(plan.contains("ordered index"), "unexpected plan:\n{plan}");
    // Compare with the same query whose sort cannot use the index.
    differential(
        &database,
        source,
        "events | where tier == 3 | sort amount desc, id | take 5 | pick id, amount",
    );
}

#[test]
fn a_unique_index_still_rejects_a_duplicate() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection u { id: u64 primary, code: string(20) }",
    );
    run(
        &database,
        "create unique index u_code on u (code descending)",
    );
    run(&database, r#"u | insert { id: 1, code: "a" }"#);
    let error = database
        .execute(r#"u | insert { id: 2, code: "a" }"#)
        .expect_err("a descending unique index still rejects a duplicate");
    assert!(
        format!("{error}").contains("twice") || format!("{error}").contains("unique"),
        "unexpected: {error}"
    );
}

#[test]
fn a_descending_index_survives_a_reopen() {
    let directory = TempDir::new().unwrap();
    {
        let database = open(directory.path());
        schema(&database, "index by_amount on amount desc");
        fill(&database, 2_000);
        let before = run(
            &database,
            "events | sort amount desc | take 10 | pick amount",
        )
        .rows;
        // Persist for the reopen.
        drop(before);
    }
    let database = open(directory.path());
    let after = run(
        &database,
        "events | sort amount desc | take 10 | pick amount",
    );
    let plan = plan(
        &database,
        "events | sort amount desc | take 10 | pick amount",
    );
    assert!(plan.contains("ordered index"), "unexpected plan:\n{plan}");
    let amounts: Vec<i64> = after
        .column("amount")
        .unwrap()
        .into_iter()
        .map(|value| match value {
            Value::I64(value) => value,
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(amounts[0], 999);
    assert!(amounts.windows(2).all(|pair| pair[0] >= pair[1]));
}

#[test]
fn a_range_over_a_descending_index_agrees_with_a_full_scan() {
    // A descending index stores its field inverted, so a range over it has to
    // invert its bounds. A build that got this wrong returned *no* rows for a
    // range that the full scan answered: the planner would choose the index
    // and the answer would silently become empty.
    let directory = TempDir::new().unwrap();
    let indexed = open(directory.path());
    schema(&indexed, "index by_amount on amount desc");
    fill(&indexed, 3_000);

    let plain_directory = directory.path().join("plain");
    std::fs::create_dir_all(&plain_directory).unwrap();
    let plain = open(&plain_directory);
    schema(&plain, "");
    fill(&plain, 3_000);

    // The row *set* is what this test pins: an index scan delivers its rows
    // in index order, which the query did not ask to reorder, so the two plans
    // agree on the rows and not on their order unless the statement sorts.
    for source in [
        "events | where amount > 900 and amount < 950 | sort id | pick id, amount",
        "events | where amount >= 900 and amount <= 950 | sort id | pick id, amount",
        "events | where amount < 100 | sort id | pick id, amount",
        "events | where amount > 990 | sort id | pick id, amount",
        "events | where amount == 500 | sort id | pick id, amount",
        "events | where amount >= 500 | sort amount | take 10 | pick amount",
    ] {
        let with_index = run(&indexed, source);
        let without = run(&plain, source);
        assert_eq!(
            with_index.rows, without.rows,
            "the descending index disagreed for: {source}"
        );
        assert!(
            !with_index.rows.is_empty(),
            "the range returned nothing, which is the signature of an \
             uninverted bound: {source}"
        );
    }
}
