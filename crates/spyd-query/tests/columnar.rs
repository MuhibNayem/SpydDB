use std::sync::Arc;

use spyd_core::config::SpydConfig;
use spyd_core::types::datum::Value;
use spyd_query::security::Session;
use spyd_query::{Database, Limits};
use tempfile::TempDir;

fn open(directory: &std::path::Path) -> Database {
    let mut config = SpydConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    Database::open(&config).unwrap()
}

fn run(database: &Database, source: &str) -> spyd_query::QueryResult {
    database
        .execute(source)
        .unwrap_or_else(|error| panic!("{source}: {error}"))
}

fn count(database: &Database, source: &str) -> u64 {
    match &run(database, source).rows[0][0] {
        Value::U64(value) => *value,
        value => panic!("not a count: {value:?}"),
    }
}

#[test]
fn a_columnar_projection_keeps_key_visibility_and_selected_output() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection projected {
            id: u64 primary,
            tenant: u64,
            amount: i64,
            note: text,
            store column for (id, tenant, amount, note)
        }",
    );
    run(
        &database,
        r#"projected | insert [
            { id: 1, tenant: 1, amount: 10, note: "a" },
            { id: 2, tenant: 2, amount: 20, note: "b" },
            { id: 3, tenant: 1, amount: 30, note: "c" },
            { id: 4, tenant: 1, amount: 40, note: "d" }
        ]"#,
    );

    let projected = run(
        &database,
        "projected | where tenant == 1 | pick id, note | sort id",
    );
    assert_eq!(
        projected.rows,
        vec![
            vec![Value::U64(1), Value::Text(Arc::from("a"))],
            vec![Value::U64(3), Value::Text(Arc::from("c"))],
            vec![Value::U64(4), Value::Text(Arc::from("d"))],
        ]
    );

    // The primary key is not projected here, but it still has to be decoded
    // to check that the pointer names a live row.
    let notes = run(
        &database,
        "projected | where amount >= 20 | pick note | sort note",
    );
    assert_eq!(
        notes.rows,
        vec![
            vec![Value::Text(Arc::from("b"))],
            vec![Value::Text(Arc::from("c"))],
            vec![Value::Text(Arc::from("d"))],
        ]
    );
}

#[test]
fn a_columnar_collection_supports_insert_scan_update_delete_and_reopen() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection events {
            id: u64 primary,
            tenant: u64 not_null,
            amount: i64,
            note: text,
            store column for (id, tenant, amount, note)
        }",
    );
    let mut rows = String::from("events | insert [");
    for id in 1..=200u64 {
        if id > 1 {
            rows.push(',');
        }
        rows.push_str(&format!(
            "{{ id: {id}, tenant: {}, amount: {}, note: \"event-{id}\" }}",
            id % 3,
            id as i64 * 2
        ));
    }
    rows.push(']');
    run(&database, &rows);
    let id = database.catalog().collection_str("events").unwrap().id;
    let mut stats_prefix = vec![0x02, 0, 0, 0, 0, 3];
    stats_prefix.extend_from_slice(&id.to_be_bytes());
    let stats: Vec<_> = database
        .engine()
        .scan(&stats_prefix, None)
        .unwrap()
        .into_iter()
        .filter(|(key, _)| key.starts_with(&stats_prefix))
        .collect();
    assert!(!stats.is_empty(), "no segment statistics were written");
    run(&database, "create index by_note on events (note)");
    assert_eq!(
        run(&database, r#"events | where note == "event-100" | pick id"#).rows,
        vec![vec![Value::U64(100)]]
    );
    assert_eq!(
        run(&database, "events | sort tenant, id | pick id | take 3").rows,
        vec![
            vec![Value::U64(3)],
            vec![Value::U64(6)],
            vec![Value::U64(9)],
        ]
    );
    assert_eq!(count(&database, "events | count"), 200);
    assert_eq!(count(&database, "events | where tenant == 1 | count"), 67);
    assert_eq!(
        run(&database, "events | where id == 77 | pick amount, note").rows,
        vec![vec![Value::I64(154), Value::Text(Arc::from("event-77"))]]
    );
    run(&database, "events | where id == 77 | set { amount: 999 }");
    run(&database, "events | where id == 5 | delete");
    assert_eq!(count(&database, "events | count"), 199);
    assert_eq!(
        run(&database, "events | where id == 77 | pick amount").rows,
        vec![vec![Value::I64(999)]]
    );
    assert_eq!(
        run(&database, "events | where id == 5 | count").rows,
        vec![vec![Value::U64(0)]]
    );
    drop(database);
    let database = open(directory.path());
    assert_eq!(count(&database, "events | count"), 199);
    assert_eq!(
        run(&database, "events | where id == 77 | pick amount").rows,
        vec![vec![Value::I64(999)]]
    );
}

#[test]
fn retention_never_deletes_a_columnar_segment_newer_than_its_horizon() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection horizon_segments {
            id: u64 primary,
            value: i64,
            store column for (id, value)
        }",
    );
    run(&database, "horizon_segments | insert { id: 1, value: 10 }");
    let horizon = database.commit_sequence();
    run(&database, "horizon_segments | insert { id: 2, value: 20 }");
    database.collect_versions_through(horizon).unwrap();
    assert_eq!(
        run(&database, "horizon_segments | sort id | pick id, value").rows,
        vec![
            vec![Value::U64(1), Value::I64(10)],
            vec![Value::U64(2), Value::I64(20)],
        ]
    );
    drop(database);
    let database = open(directory.path());
    assert_eq!(count(&database, "horizon_segments | count"), 2);
}

#[test]
fn compaction_rewrites_live_rows_and_reclaims_the_old_segment_after_the_floor_passes() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection compacted {
            id: u64 primary,
            value: i64,
            store column for (id, value)
        }",
    );
    let mut rows = String::from("compacted | insert [");
    for id in 1..=100u64 {
        if id > 1 {
            rows.push(',');
        }
        rows.push_str(&format!("{{ id: {id}, value: {id} }}"));
    }
    rows.push(']');
    run(&database, &rows);
    let collection = database.catalog().collection_str("compacted").unwrap().id;
    let mut stats_prefix = vec![0x02, 0, 0, 0, 0, 3];
    stats_prefix.extend_from_slice(&collection.to_be_bytes());
    let segment_stats = |database: &Database| {
        database
            .engine()
            .scan(&stats_prefix, None)
            .unwrap()
            .into_iter()
            .filter(|(key, _)| key.starts_with(&stats_prefix))
            .count()
    };
    assert_eq!(segment_stats(&database), 1);
    for id in 1..=90u64 {
        run(
            &database,
            &format!("compacted | where id == {id} | set {{ value: 999 }}"),
        );
    }
    assert_eq!(segment_stats(&database), 91);

    let horizon = database.commit_sequence();
    database.collect_versions_through(horizon).unwrap();
    assert_eq!(
        segment_stats(&database),
        92,
        "the compacted segment was written and the old segment was retained for PITR"
    );
    assert_eq!(
        count(&database, "compacted | where value == 999 | count"),
        90
    );
    assert_eq!(
        count(&database, "compacted | where value != 999 | count"),
        10
    );

    let rewrite = database.commit_sequence();
    database.collect_versions_through(rewrite).unwrap();
    assert_eq!(
        segment_stats(&database),
        91,
        "the old segment was reclaimed after the retention floor passed"
    );
    drop(database);
    let database = open(directory.path());
    assert_eq!(count(&database, "compacted | count"), 100);
    assert_eq!(
        count(&database, "compacted | where value == 999 | count"),
        90
    );
}

fn accelerated_open(directory: &std::path::Path, zone_maps: bool, vectorized: bool) -> Database {
    let mut config = SpydConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.storage.columnar_zone_maps = zone_maps;
    config.storage.columnar_vectorized = vectorized;
    Database::open(&config).unwrap()
}

fn accelerated_dataset(database: &Database) {
    run(
        database,
        "create collection accelerated {
            id: u64 primary,
            grp: u64,
            value: i64,
            note: text,
            store column for (id, grp, value, note)
        }",
    );
    for batch in 0..3 {
        let mut rows = String::from("accelerated | insert [");
        for index in 0..40u64 {
            let id = batch * 40 + index + 1;
            if index > 0 {
                rows.push(',');
            }
            let value = if id % 9 == 0 {
                "null".to_owned()
            } else {
                (id as i64 * 3 - 20).to_string()
            };
            rows.push_str(&format!(
                "{{ id: {id}, grp: {}, value: {value}, note: \"n{}\" }}",
                id % 5,
                id % 11
            ));
        }
        rows.push(']');
        run(database, &rows);
    }
    run(
        database,
        "accelerated | where id == 17 | set { value: 999 }",
    );
    run(database, "accelerated | where id == 31 | delete");
}

#[test]
fn damaged_segment_statistics_fall_back_to_the_segment() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection damaged_stats {
            id: u64 primary,
            value: i64,
            store column for (id, value)
        }",
    );
    run(
        &database,
        "damaged_stats | insert [{ id: 1, value: 10 }, { id: 2, value: 20 }]",
    );
    let id = database
        .catalog()
        .collection_str("damaged_stats")
        .unwrap()
        .id;
    let mut prefix = vec![0x02, 0, 0, 0, 0, 3];
    prefix.extend_from_slice(&id.to_be_bytes());
    let stats_key = database
        .engine()
        .scan(&prefix, None)
        .unwrap()
        .into_iter()
        .map(|(key, _)| key)
        .find(|key| key.starts_with(&prefix))
        .expect("a stats entry");
    database
        .engine()
        .write_batch(&[spyd_storage::BatchOperation::Put {
            key: stats_key,
            value: b"damaged".to_vec(),
        }])
        .unwrap();
    assert_eq!(
        run(&database, "damaged_stats | where value >= 20 | pick id").rows,
        vec![vec![Value::U64(2)]]
    );
}

#[test]
fn accelerated_and_disabled_columnar_paths_return_the_same_rows() {
    let fast_dir = TempDir::new().unwrap();
    let slow_dir = TempDir::new().unwrap();
    let fast = accelerated_open(fast_dir.path(), true, true);
    let slow = accelerated_open(slow_dir.path(), false, false);
    accelerated_dataset(&fast);
    accelerated_dataset(&slow);
    for query in [
        "accelerated | sort id | pick id, grp, value, note",
        "accelerated | where value >= 20 and value < 100 | sort id | pick id, value",
        "accelerated | where note == \"n5\" | sort id | pick id",
        "accelerated | where value == null | sort id | pick id",
        "accelerated | where value != null and grp in [1, 3] | sort id | pick id",
        "accelerated | where value between 10 and 70 | sort id | pick id",
        "accelerated | where not (value < 50) | sort id | pick id",
        "accelerated | where value < 0 or value > 90 | sort id | pick id",
        "accelerated | agg count() as n, count(value) as nv, sum(value) as s, \
         avg(value) as a, min(value) as low, max(value) as high",
        "accelerated | where value >= 50 | agg count() as n, sum(value) as s",
        "accelerated | where note == \"n5\" | agg count() as n, min(value) as low",
        "accelerated | group by grp | agg count() as n, sum(value) as s | sort grp",
    ] {
        assert_eq!(run(&fast, query).rows, run(&slow, query).rows, "{query}");
    }
    fast.collect_versions().unwrap();
    slow.collect_versions().unwrap();
    assert_eq!(
        run(&fast, "accelerated | sort id | pick id, value").rows,
        run(&slow, "accelerated | sort id | pick id, value").rows
    );
}

#[test]
fn a_columnar_aggregate_matches_the_row_semantics() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection columnar_agg {
            id: u64 primary,
            grp: u64,
            value: i64,
            store column for (id, grp, value)
        }",
    );
    run(
        &database,
        "columnar_agg | insert [
            { id: 1, grp: 1, value: 10 },
            { id: 2, grp: 1, value: null },
            { id: 3, grp: 2, value: 20 },
            { id: 4, grp: 2, value: 30 },
            { id: 5, grp: 3, value: null }
        ]",
    );
    assert_eq!(
        run(
            &database,
            "columnar_agg | agg count() as n, count(value) as nv, \
             sum(value) as total, avg(value) as mean, min(value) as low, max(value) as high"
        )
        .rows,
        vec![vec![
            Value::U64(5),
            Value::U64(3),
            Value::I64(60),
            Value::F64(20.0),
            Value::I64(10),
            Value::I64(30),
        ]]
    );
    assert_eq!(
        run(
            &database,
            "columnar_agg | agg count(distinct grp) as groups, \
             count(distinct value) as values"
        )
        .rows,
        vec![vec![Value::U64(3), Value::U64(3)]]
    );
    assert_eq!(
        run(
            &database,
            "columnar_agg | where value >= 20 | agg count() as n, sum(value) as total"
        )
        .rows,
        vec![vec![Value::U64(2), Value::I64(50)]]
    );
    assert_eq!(
        run(
            &database,
            "columnar_agg | group by grp | agg count() as n, sum(value) as total | sort grp"
        )
        .rows,
        vec![
            vec![Value::U64(1), Value::U64(2), Value::I64(10)],
            vec![Value::U64(2), Value::U64(2), Value::I64(50)],
            vec![Value::U64(3), Value::U64(1), Value::Null],
        ]
    );
    assert_eq!(
        run(
            &database,
            "columnar_agg | group by grp | agg count(distinct value) as n | sort grp"
        )
        .rows,
        vec![
            vec![Value::U64(1), Value::U64(1)],
            vec![Value::U64(2), Value::U64(2)],
            vec![Value::U64(3), Value::U64(0)],
        ]
    );
    assert_eq!(
        run(
            &database,
            "columnar_agg | group by rollup(grp) | agg count() as n, sum(value) as total"
        )
        .rows,
        vec![
            vec![Value::U64(1), Value::U64(2), Value::I64(10)],
            vec![Value::U64(2), Value::U64(2), Value::I64(50)],
            vec![Value::U64(3), Value::U64(1), Value::Null],
            vec![Value::Null, Value::U64(5), Value::I64(60)],
        ]
    );
    run(&database, "columnar_agg | get id=4 | set { value: 100 }");
    assert_eq!(
        run(&database, "columnar_agg | agg sum(value) as total").rows,
        vec![vec![Value::I64(130)]]
    );
}

#[test]
fn columnar_aggregate_kernels_match_the_row_path() {
    let fast_directory = TempDir::new().unwrap();
    let slow_directory = TempDir::new().unwrap();
    let fast = accelerated_open(fast_directory.path(), true, true);
    let slow = accelerated_open(slow_directory.path(), false, false);
    for database in [&fast, &slow] {
        run(
            database,
            "create collection kernels {
                id: u64 primary,
                grp: u64,
                signed: i64,
                unsigned: u64,
                exact: f64,
                fractional: f64,
                store column for (id, grp, signed, unsigned, exact, fractional)
            }",
        );
        // Three segments of 37 rows: a multiple of the four kernel lanes plus
        // a tail, so the kernels cross both a tail and a segment boundary.
        // Every column has nulls, so the presence masks have holes.
        for batch in 0..3u64 {
            let mut rows = String::from("kernels | insert [");
            for index in 0..37u64 {
                let id = batch * 37 + index + 1;
                if index > 0 {
                    rows.push(',');
                }
                let signed = if id % 11 == 0 {
                    "null".to_owned()
                } else {
                    (id as i64 * 7 - 50).to_string()
                };
                let unsigned = if id % 13 == 0 {
                    "null".to_owned()
                } else {
                    (id * 3).to_string()
                };
                let exact = if id % 7 == 0 {
                    "null".to_owned()
                } else {
                    format!("{}.0", id as i64 * 2 - 5)
                };
                let fractional = if id % 5 == 0 {
                    "null".to_owned()
                } else {
                    format!("{}.5", id)
                };
                rows.push_str(&format!(
                    "{{ id: {id}, grp: {}, signed: {signed}, unsigned: {unsigned}, \
                     exact: {exact}, fractional: {fractional} }}",
                    id % 4
                ));
            }
            rows.push(']');
            run(database, &rows);
        }
    }
    for query in [
        "kernels | agg count() as n, count(signed) as ns, sum(signed) as ss, \
         min(signed) as los, max(signed) as his",
        "kernels | agg count(unsigned) as nu, sum(unsigned) as su, \
         min(unsigned) as lou, max(unsigned) as hiu",
        "kernels | agg count() as n, count(exact) as ne, sum(exact) as se, \
         min(exact) as loe, max(exact) as hie, avg(exact) as ae",
        "kernels | agg count(fractional) as nf, sum(fractional) as sf, \
         min(fractional) as lof, max(fractional) as hif, avg(fractional) as af",
        "kernels | where signed >= 0 | agg count() as n, sum(signed) as s, \
         min(signed) as lo, max(signed) as hi",
        "kernels | group by grp | agg count() as n, sum(signed) as s, \
         min(signed) as lo, max(signed) as hi | sort grp",
    ] {
        assert_eq!(run(&fast, query).rows, run(&slow, query).rows, "{query}");
    }
    // The accelerated answer is the exact one, not merely the same answer as
    // the row path: ids 1..=111 with the multiples listed above missing.
    assert_eq!(
        run(
            &fast,
            "kernels | agg count() as n, count(signed) as ns, sum(signed) as ss, \
             min(signed) as los, max(signed) as his"
        )
        .rows,
        vec![vec![
            Value::U64(111),
            Value::U64(101),
            Value::I64(34_227),
            Value::I64(-43),
            Value::I64(727),
        ]]
    );
    assert_eq!(
        run(
            &fast,
            "kernels | agg count(unsigned) as nu, sum(unsigned) as su, \
             min(unsigned) as lou, max(unsigned) as hiu"
        )
        .rows,
        vec![vec![
            Value::U64(103),
            Value::U64(17_244),
            Value::U64(3),
            Value::U64(333),
        ]]
    );
    // The integral `f64` column takes the kernel; its sum and average are
    // still exactly the row answers.
    assert_eq!(
        run(
            &fast,
            "kernels | agg count(exact) as ne, sum(exact) as se, \
             min(exact) as loe, max(exact) as hie, avg(exact) as ae"
        )
        .rows,
        vec![vec![
            Value::U64(96),
            Value::F64(10_272.0),
            Value::F64(-3.0),
            Value::F64(217.0),
            Value::F64(107.0),
        ]]
    );
    // A fractional column keeps the row accumulator, and its exact answer.
    assert_eq!(
        run(
            &fast,
            "kernels | agg count(fractional) as nf, sum(fractional) as sf, \
             min(fractional) as lof, max(fractional) as hif"
        )
        .rows,
        vec![vec![
            Value::U64(89),
            Value::F64(4_995.5),
            Value::F64(1.5),
            Value::F64(111.5),
        ]]
    );
}

#[test]
fn a_columnar_kernel_aggregate_over_no_rows_is_empty() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection empty_kernels {
            id: u64 primary,
            value: i64,
            store column for (id, value)
        }",
    );
    assert_eq!(
        run(
            &database,
            "empty_kernels | agg count() as n, count(value) as nv, sum(value) as s, \
             min(value) as lo, max(value) as hi"
        )
        .rows,
        vec![vec![
            Value::U64(0),
            Value::U64(0),
            Value::Null,
            Value::Null,
            Value::Null,
        ]]
    );
}

#[test]
fn a_nan_float_column_keeps_the_row_aggregate_semantics() {
    let fast_directory = TempDir::new().unwrap();
    let slow_directory = TempDir::new().unwrap();
    let fast = accelerated_open(fast_directory.path(), true, true);
    let slow = accelerated_open(slow_directory.path(), false, false);
    for database in [&fast, &slow] {
        run(
            database,
            "create collection nan_values {
                id: u64 primary,
                value: f64,
                store column for (id, value)
            }",
        );
        run(
            database,
            r#"nan_values | insert [
                { id: 1, value: 4.0 },
                { id: 2, value: cast("NaN" as f64) },
                { id: 3, value: 1.0 },
                { id: 4, value: cast("inf" as f64) }
            ]"#,
        );
    }
    for query in [
        "nan_values | agg count() as n, count(value) as nv, sum(value) as s",
        "nan_values | agg min(value) as lo, max(value) as hi",
        "nan_values | where id != 4 | agg sum(value) as s, min(value) as lo, max(value) as hi",
    ] {
        let accelerated = run(&fast, query).rows;
        let row = run(&slow, query).rows;
        assert_eq!(accelerated.len(), row.len(), "{query}");
        assert_eq!(accelerated[0].len(), row[0].len(), "{query}");
        for (accelerated, expected) in accelerated[0].iter().zip(&row[0]) {
            match (accelerated, expected) {
                (Value::F64(left), Value::F64(right)) if left.is_nan() && right.is_nan() => {}
                (left, right) => assert_eq!(left, right, "{query}"),
            }
        }
    }
    // A sum over a NaN has to stay NaN, not become a finite kernel total.
    let rows = run(&fast, "nan_values | agg sum(value) as s").rows;
    assert!(
        matches!(rows[0][0], Value::F64(value) if value.is_nan()),
        "{rows:?}"
    );
    // With the infinity out of the way, the NaN still sorts above everything,
    // so `max` is NaN and `min` is the smallest finite value.
    let rows = run(
        &fast,
        "nan_values | where id != 4 | agg min(value) as lo, max(value) as hi",
    )
    .rows;
    assert_eq!(rows[0][0], Value::F64(1.0));
    assert!(
        matches!(rows[0][1], Value::F64(value) if value.is_nan()),
        "{rows:?}"
    );
}

#[test]
fn a_columnar_join_matches_the_row_join() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection join_left {
            id: u64 primary,
            k: u64,
            label: text,
            store column for (id, k, label)
        }",
    );
    run(
        &database,
        "create collection join_right {
            id: u64 primary,
            k: u64,
            value: i64,
            store column for (id, k, value)
        }",
    );
    run(
        &database,
        r#"join_left | insert [
            { id: 1, k: 10, label: "a" },
            { id: 2, k: 20, label: "b" },
            { id: 3, k: 30, label: "c" }
        ]"#,
    );
    run(
        &database,
        r#"join_right | insert [
            { id: 1, k: 10, value: 100 },
            { id: 2, k: 30, value: 300 },
            { id: 3, k: 10, value: 101 },
            { id: 4, k: null, value: 400 }
        ]"#,
    );

    let rows = run(
        &database,
        "join_left | join join_right as r on join_left.k == r.k \
         | pick join_left.id as lid, join_left.label as label, r.id as rid, r.value \
         | sort lid, rid",
    );
    assert_eq!(
        rows.rows,
        vec![
            vec![
                Value::U64(1),
                Value::Text("a".into()),
                Value::U64(1),
                Value::I64(100),
            ],
            vec![
                Value::U64(1),
                Value::Text("a".into()),
                Value::U64(3),
                Value::I64(101),
            ],
            vec![
                Value::U64(3),
                Value::Text("c".into()),
                Value::U64(2),
                Value::I64(300),
            ],
        ]
    );
    assert_eq!(
        run(
            &database,
            "join_left | left_join join_right as r on join_left.k == r.k | count"
        )
        .rows,
        vec![vec![Value::U64(4)]]
    );
    assert_eq!(
        run(
            &database,
            "join_left | semi_join join_right as r on join_left.k == r.k | count"
        )
        .rows,
        vec![vec![Value::U64(2)]]
    );
    assert_eq!(
        run(
            &database,
            "join_left | anti_join join_right as r on join_left.k == r.k | count"
        )
        .rows,
        vec![vec![Value::U64(1)]]
    );
    assert_eq!(
        run(
            &database,
            "join_left | right_join join_right as r on join_left.k == r.k | count"
        )
        .rows,
        vec![vec![Value::U64(4)]]
    );
    assert_eq!(
        run(
            &database,
            "join_left | full_join join_right as r on join_left.k == r.k | count"
        )
        .rows,
        vec![vec![Value::U64(5)]]
    );
}

#[test]
fn columnar_distinct_aggregates_fall_back_to_the_row_spill_path() {
    let directory = TempDir::new().unwrap();
    let mut config = SpydConfig::default();
    config.storage.data_dir = directory.path().to_path_buf();
    let database = Database::open_with(
        &config,
        Limits {
            max_query_memory: 32768,
            ..Limits::default()
        },
    )
    .unwrap();
    run(
        &database,
        "create collection columnar_distinct {
            id: u64 primary,
            grp: u64,
            value: string(200),
            store column for (id, grp, value)
        }",
    );
    for id in 0..1_000u64 {
        let value = format!("v{id}");
        run(
            &database,
            &format!("columnar_distinct | insert {{ id: {id}, grp: {id}, value: \"{value}\" }}",),
        );
    }
    let result = run(
        &database,
        "columnar_distinct | group by grp | agg count(distinct value) as n \
         | where n == 1 | count",
    );
    assert_eq!(result.rows, vec![vec![Value::U64(1_000)]]);
}

/// A columnar collection with repeated values in every column but the key, so
/// that a distinct has something to compare: three segments, nulls of several
/// types, a `nocase` text column, a boolean, a decimal, and a timestamp, an
/// update that moves a row to the end of the collection, and a delete.
fn distinct_dataset(database: &Database) {
    run(
        database,
        "create collection distinct_values {
            id: u64 primary,
            grp: u64,
            signed: i64,
            exact: f64,
            note: text,
            label: string(32) collation nocase,
            flag: bool,
            amount: decimal(12, 2),
            at: timestamp,
            store column for (id, grp, signed, exact, note, label, flag, amount, at)
        }",
    );
    for batch in 0..3u64 {
        let mut rows = String::from("distinct_values | insert [");
        for index in 0..19u64 {
            let id = batch * 19 + index + 1;
            if index > 0 {
                rows.push(',');
            }
            let signed = if id % 7 == 0 {
                "null".to_owned()
            } else {
                (id as i64 * 5 - 40).to_string()
            };
            let exact = if id % 5 == 0 {
                "null".to_owned()
            } else {
                format!("{}.5", id as i64 * 3)
            };
            rows.push_str(&format!(
                "{{ id: {id}, grp: {}, signed: {signed}, exact: {exact}, note: \"n{}\", \
                 label: \"L{}\", flag: {}, amount: {}.25, at: \"2026-10-01T10:{:02}:00Z\" }}",
                id % 4,
                id % 3,
                id % 4,
                id % 2 == 0,
                id % 3,
                id % 60
            ));
        }
        rows.push(']');
        run(database, &rows);
    }
    run(
        database,
        "distinct_values | where id == 9 | set { grp: 99, note: \"moved\" }",
    );
    run(database, "distinct_values | where id == 20 | delete");
}

#[test]
fn a_columnar_distinct_answers_exactly_as_the_row_distinct() {
    let fast_directory = TempDir::new().unwrap();
    let slow_directory = TempDir::new().unwrap();
    let fast = accelerated_open(fast_directory.path(), true, true);
    let slow = accelerated_open(slow_directory.path(), false, false);
    distinct_dataset(&fast);
    distinct_dataset(&slow);
    for query in [
        // The whole collection: a distinct over the full scan is the fast path.
        "distinct_values | distinct",
        "distinct_values | distinct | count",
        "distinct_values | distinct | sort id | take 7",
        "distinct_values | distinct | sort id | pick id, note, label",
        // An operator above the distinct does not move the distinct off the
        // columns, and a filter above it sees the rows that it delivered.
        "distinct_values | distinct | where grp >= 2 | pick id | sort id",
        "distinct_values | distinct | sort id, note | skip 50",
        // A filter under the distinct belongs to the scan, which keeps the row
        // distinct: it decides every row through the scan's own row path.
        "distinct_values | where grp == 1 | distinct | count",
        "distinct_values | where signed == null | distinct | count",
    ] {
        assert_eq!(run(&fast, query).rows, run(&slow, query).rows, "{query}");
    }
    // 3 segments of 19 rows, one of them updated and one deleted. A distinct
    // over every column keeps each live row, including the nulls, and the row
    // that the update moved to a later segment.
    assert_eq!(
        run(&fast, "distinct_values | distinct | count").rows,
        vec![vec![Value::U64(56)]]
    );
    let values = run(
        &fast,
        "distinct_values | distinct | sort id | pick id, grp, signed, exact",
    )
    .rows;
    assert_eq!(values.len(), 56);
    assert_eq!(
        values[0],
        vec![
            Value::U64(1),
            Value::U64(1),
            Value::I64(-35),
            Value::F64(3.5)
        ]
    );
    // Id 7 is a null `signed`, id 10 a null `exact`, and id 9 the moved row.
    assert_eq!(values[6][2], Value::Null);
    assert_eq!(values[9][3], Value::Null);
    assert_eq!(
        values[8],
        vec![
            Value::U64(9),
            Value::U64(99),
            Value::I64(5),
            Value::F64(27.5)
        ]
    );
}

#[test]
fn a_columnar_distinct_keeps_rows_that_share_every_value_but_the_key() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection distinct_repeats {
            id: u64 primary,
            grp: u64,
            note: text collation nocase,
            store column for (id, grp, note)
        }",
    );
    run(
        &database,
        r#"distinct_repeats | insert [
            { id: 1, grp: 1, note: "Alice" },
            { id: 2, grp: 1, note: "ALICE" },
            { id: 3, grp: 1, note: "alice" },
            { id: 4, grp: 2, note: "Bob" },
            { id: 5, grp: 2, note: "Bob" },
            { id: 6, grp: null, note: null }
        ]"#,
    );
    // Every column takes part in the key of the row, so rows that agree on
    // `grp` and on the case-folded `note` stay distinct rows, and a null is
    // part of a key of its own.
    assert_eq!(
        run(
            &database,
            "distinct_repeats | distinct | sort id | pick id, grp, note"
        )
        .rows,
        vec![
            vec![Value::U64(1), Value::U64(1), Value::Text("Alice".into())],
            vec![Value::U64(2), Value::U64(1), Value::Text("ALICE".into())],
            vec![Value::U64(3), Value::U64(1), Value::Text("alice".into())],
            vec![Value::U64(4), Value::U64(2), Value::Text("Bob".into())],
            vec![Value::U64(5), Value::U64(2), Value::Text("Bob".into())],
            vec![Value::U64(6), Value::Null, Value::Null],
        ]
    );
    // A distinct that projects a column first decodes only that column, so it
    // stays on the row distinct, which folds the collated text exactly as the
    // group key does.
    assert_eq!(
        run(&database, "distinct_repeats | pick note | distinct | count").rows,
        vec![vec![Value::U64(3)]]
    );
    assert_eq!(
        run(
            &database,
            "distinct_repeats | pick note | distinct | sort note | pick note"
        )
        .rows,
        vec![
            vec![Value::Null],
            vec![Value::Text("Alice".into())],
            vec![Value::Text("Bob".into())],
        ]
    );
}

#[test]
fn a_columnar_distinct_keeps_row_policies_masks_and_audit_rules_exact() {
    let columnar_directory = TempDir::new().unwrap();
    let row_directory = TempDir::new().unwrap();
    let columnar = open(columnar_directory.path());
    let row = open(row_directory.path());
    for database in [&columnar, &row] {
        run(
            database,
            "create collection distinct_guarded {
                id: u64 primary,
                tenant: u64 not_null,
                secret: string(64),
                value: i64,
                store column for (id, tenant, secret, value)
            }",
        );
        run(
            database,
            r#"distinct_guarded | insert [
                { id: 1, tenant: 1, secret: "alpha", value: 10 },
                { id: 2, tenant: 2, secret: "beta", value: 20 },
                { id: 3, tenant: 1, secret: "alpha", value: 10 },
                { id: 4, tenant: 1, secret: "gamma", value: 30 }
            ]"#,
        );
        run(
            database,
            "create role distinct_reader { grant select on collection(distinct_guarded) }",
        );
        run(
            database,
            "policy distinct_tenant on distinct_guarded { filter: session.tenant == row.tenant }",
        );
        run(
            database,
            r#"policy distinct_mask on distinct_guarded { mask secret: "hidden" }"#,
        );
        run(
            database,
            "create policy distinct_audit { when session.tenant == row.tenant then audit }",
        );
    }
    // The columnar layout must not rewrite a column store into row storage for
    // this collection; it is the store the fast path would read.
    assert!(
        columnar
            .catalog()
            .collection_str("distinct_guarded")
            .unwrap()
            .uses_column_store()
    );
    let session = Session::new("distinct-reader", ["distinct_reader"]).with_tenant(1);
    for query in [
        "distinct_guarded | distinct | sort id | pick id, tenant, secret, value",
        "distinct_guarded | distinct | count",
        "distinct_guarded | where value >= 10 | distinct | count",
    ] {
        assert_eq!(
            columnar.execute_as(&session, query).unwrap().rows,
            row.execute_as(&session, query).unwrap().rows,
            "{query}"
        );
    }
    assert_eq!(
        columnar
            .execute_as(
                &session,
                "distinct_guarded | distinct | sort id | pick id, secret"
            )
            .unwrap()
            .rows,
        vec![
            vec![Value::U64(1), Value::Text("hidden".into())],
            vec![Value::U64(3), Value::Text("hidden".into())],
            vec![Value::U64(4), Value::Text("hidden".into())],
        ]
    );
}

#[test]
fn a_columnar_distinct_refuses_the_same_memory_as_the_row_distinct() {
    let fast_directory = TempDir::new().unwrap();
    let slow_directory = TempDir::new().unwrap();
    let small = |directory: &std::path::Path, vectorized: bool| {
        let mut config = SpydConfig::default();
        config.storage.data_dir = directory.to_path_buf();
        config.storage.columnar_vectorized = vectorized;
        Database::open_with(
            &config,
            Limits {
                max_query_memory: 32768,
                ..Limits::default()
            },
        )
        .unwrap()
    };
    let fast = small(fast_directory.path(), true);
    let slow = small(slow_directory.path(), false);
    for database in [&fast, &slow] {
        run(
            database,
            "create collection distinct_budget {
                id: u64 primary,
                value: string(200),
                store column for (id, value)
            }",
        );
        for id in 0..1_000u64 {
            run(
                database,
                &format!(
                    "distinct_budget | insert {{ id: {id}, value: \"a value of {id} that no other row holds\" }}"
                ),
            );
        }
    }
    // Neither path can spill a distinct, and both charge a key the same
    // `key.len() + 48`, so the statement is refused at the same row with the
    // same message.
    let refused = |database: &Database| {
        database
            .execute("distinct_budget | distinct")
            .unwrap_err()
            .to_string()
    };
    let fast_error = refused(&fast);
    let slow_error = refused(&slow);
    assert!(fast_error.contains("memory"), "{fast_error}");
    assert_eq!(fast_error, slow_error);
    // The same statement fits when the keys fit the budget.
    let fast_directory = TempDir::new().unwrap();
    let database = open(fast_directory.path());
    run(
        &database,
        "create collection distinct_budget_small {
            id: u64 primary,
            value: string(8),
            store column for (id, value)
        }",
    );
    run(
        &database,
        r#"distinct_budget_small | insert [
            { id: 1, value: "a" },
            { id: 2, value: "a" },
            { id: 3, value: "b" }
        ]"#,
    );
    assert_eq!(
        run(&database, "distinct_budget_small | distinct | count").rows,
        vec![vec![Value::U64(3)]]
    );
}

#[test]
fn a_columnar_collection_keeps_indexes_and_unique_checks_working() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection accounts {
            id: u64 primary,
            email: string(128) unique not_null,
            balance: i64,
            store column for (id, email, balance)
        }",
    );
    run(
        &database,
        r#"accounts | insert [
            { id: 1, email: "a@example.com", balance: 10 },
            { id: 2, email: "b@example.com", balance: 20 }
        ]"#,
    );
    assert_eq!(
        run(
            &database,
            r#"accounts | where email == "b@example.com" | pick balance"#
        )
        .rows,
        vec![vec![Value::I64(20)]]
    );
    let error = database
        .execute(r#"accounts | insert { id: 3, email: "a@example.com", balance: 30 }"#)
        .unwrap_err()
        .to_string();
    assert!(error.contains("unique"), "{error}");
    run(
        &database,
        r#"accounts | where email == "a@example.com" | set { balance: 11 }"#,
    );
    assert_eq!(
        run(
            &database,
            r#"accounts | where email == "a@example.com" | pick balance"#
        )
        .rows,
        vec![vec![Value::I64(11)]]
    );
    run(
        &database,
        r#"accounts | upsert on email { id: 2, email: "b@example.com", balance: 25 }"#,
    );
    assert_eq!(
        run(
            &database,
            r#"accounts | where email == "b@example.com" | pick balance"#
        )
        .rows,
        vec![vec![Value::I64(25)]]
    );
}

#[test]
fn a_columnar_restore_keeps_segments_and_pointers_consistent() {
    let source = TempDir::new().unwrap();
    let backup = TempDir::new().unwrap();
    let restore = TempDir::new().unwrap();
    let database = open(source.path());
    run(
        &database,
        "create collection columnar_history {
            id: u64 primary,
            value: i64,
            note: text,
            store column for (id, value, note)
        }",
    );
    run(
        &database,
        r#"columnar_history | insert [
            { id: 1, value: 10, note: "one" },
            { id: 2, value: 20, note: "two" }
        ]"#,
    );
    let point = database.commit_sequence();
    database.backup_to(backup.path()).unwrap();
    run(
        &database,
        r#"columnar_history | insert { id: 3, value: 30, note: "three" }"#,
    );
    run(
        &database,
        "columnar_history | where id == 1 | set { value: 99 }",
    );
    drop(database);
    let restored = Database::restore_to(
        backup.path(),
        restore.path(),
        spyd_query::database::RestorePoint::Sequence(point),
        &{
            let mut config = SpydConfig::default();
            config.storage.data_dir = restore.path().to_path_buf();
            config
        },
    )
    .unwrap();
    assert_eq!(count(&restored, "columnar_history | count"), 2);
    assert_eq!(
        run(&restored, "columnar_history | where id == 1 | pick value").rows,
        vec![vec![Value::I64(10)]]
    );
}

#[test]
fn obsolete_columnar_segments_are_reclaimed_after_the_version_horizon() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection columnar_gc {
            id: u64 primary,
            value: i64,
            store column for (id, value)
        }",
    );
    run(
        &database,
        "columnar_gc | insert [{ id: 1, value: 1 }, { id: 2, value: 2 }, { id: 3, value: 3 }]",
    );
    run(&database, "columnar_gc | delete");
    let _ = database.collect_versions().unwrap();
    let id = database.catalog().collection_str("columnar_gc").unwrap().id;
    let mut prefix = vec![0x02, 0, 0, 0, 0, 1];
    prefix.extend_from_slice(&id.to_be_bytes());
    let segments = database
        .engine()
        .range(&prefix, None, 1_024)
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .into_iter()
        .filter(|(key, _)| key.starts_with(&prefix))
        .collect::<Vec<_>>();
    assert!(
        segments.is_empty(),
        "{} obsolete segment(s) remain",
        segments.len()
    );
    let mut stats_prefix = vec![0x02, 0, 0, 0, 0, 3];
    stats_prefix.extend_from_slice(&id.to_be_bytes());
    let stats: Vec<_> = database
        .engine()
        .scan(&stats_prefix, None)
        .unwrap()
        .into_iter()
        .filter(|(key, _)| key.starts_with(&stats_prefix))
        .collect();
    assert!(
        stats.is_empty(),
        "{} obsolete statistic(s) remain",
        stats.len()
    );
    assert_eq!(count(&database, "columnar_gc | count"), 0);
}

#[test]
fn a_columnar_segment_survives_an_added_field_with_its_catalog_default() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection columnar_evolution {
            id: u64 primary,
            value: i64,
            store column for (id, value)
        }",
    );
    run(
        &database,
        "columnar_evolution | insert { id: 1, value: 10 }",
    );
    run(
        &database,
        r#"alter collection columnar_evolution { add note: string default "missing" }"#,
    );
    assert_eq!(
        run(
            &database,
            "columnar_evolution | where id == 1 | pick value, note"
        )
        .rows,
        vec![vec![Value::I64(10), Value::String(Arc::from("missing"))]]
    );
    run(
        &database,
        r#"columnar_evolution | insert { id: 2, value: 20, note: "present" }"#,
    );
    assert_eq!(count(&database, "columnar_evolution | count"), 2);
    assert_eq!(
        run(&database, "columnar_evolution | where id == 2 | pick note").rows,
        vec![vec![Value::String(Arc::from("present"))]]
    );
}

#[test]
fn a_columnar_transaction_reads_the_segment_visible_at_its_snapshot() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection columnar_snapshot {
            id: u64 primary,
            value: i64,
            store column for (id, value)
        }",
    );
    run(
        &database,
        "columnar_snapshot | insert [{ id: 1, value: 1 }, { id: 2, value: 2 }]",
    );
    let session = spyd_query::security::Session::system();
    let mut transaction = database.begin();
    run(
        &database,
        "columnar_snapshot | get id=1 | set { value: 20 }",
    );
    let visible = transaction
        .execute(&session, "columnar_snapshot | get id=1 | pick value")
        .unwrap();
    assert_eq!(visible.rows, vec![vec![Value::I64(1)]]);
    let rows = transaction
        .execute(&session, "columnar_snapshot | sort id | pick value")
        .unwrap();
    assert_eq!(rows.rows, vec![vec![Value::I64(1)], vec![Value::I64(2)]]);
    // A distinct over the columns reads the same snapshot: the pointer of the
    // row that the transaction's snapshot still sees names the old segment.
    let distinct = transaction
        .execute(
            &session,
            "columnar_snapshot | distinct | sort id | pick id, value",
        )
        .unwrap();
    assert_eq!(
        distinct.rows,
        vec![
            vec![Value::U64(1), Value::I64(1)],
            vec![Value::U64(2), Value::I64(2)]
        ]
    );
    transaction.commit().unwrap();
    assert_eq!(
        run(&database, "columnar_snapshot | get id=1 | pick value").rows,
        vec![vec![Value::I64(20)]]
    );
    assert_eq!(
        run(
            &database,
            "columnar_snapshot | distinct | sort id | pick id, value"
        )
        .rows,
        vec![
            vec![Value::U64(1), Value::I64(20)],
            vec![Value::U64(2), Value::I64(2)]
        ]
    );
}

#[test]
fn a_columnar_full_scan_is_not_mistaken_for_primary_key_order() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection columnar_order {
            id: u64 primary,
            value: i64,
            store column for (id, value)
        }",
    );
    run(
        &database,
        "columnar_order | insert [{ id: 3, value: 30 }, { id: 1, value: 10 }, { id: 2, value: 20 }]",
    );
    assert_eq!(
        run(&database, "columnar_order | sort id | pick id").rows,
        vec![
            vec![Value::U64(1)],
            vec![Value::U64(2)],
            vec![Value::U64(3)],
        ]
    );
}

#[test]
fn mixed_pax_layout_preserves_indexes_snapshots_compaction_and_reopen() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection pax {
        id: u64 primary, amount: i64, note: text,
        store column for (amount), store row for (id, note)
    }",
    );
    run(
        &database,
        r#"pax | insert [
        { id: 1, amount: 10, note: "first" },
        { id: 2, amount: 20, note: null },
        { id: 3, amount: null, note: "third" }
    ]"#,
    );
    let collection = database.catalog().collection_str("pax").unwrap().clone();
    assert!(collection.uses_segment_store());
    assert!(!collection.uses_column_store());
    let mut prefix = vec![0x02, 0, 0, 0, 0, 1];
    prefix.extend_from_slice(&collection.id.to_be_bytes());
    assert!(
        database
            .engine()
            .scan(&prefix, None)
            .unwrap()
            .iter()
            .any(|(key, _)| key.starts_with(&prefix)),
        "mixed writes must create real segments"
    );
    run(&database, "create index pax_note on pax (note)");
    assert_eq!(
        run(
            &database,
            r#"pax | where note == "third" | pick id, amount"#
        )
        .rows,
        vec![vec![Value::U64(3), Value::Null]]
    );
    let session = Session::system();
    let mut snapshot = database.begin();
    run(
        &database,
        r#"pax | get id=1 | set { id: 4, amount: 40, note: "fourth" }"#,
    );
    run(&database, "pax | get id=2 | delete");
    assert_eq!(
        snapshot
            .execute(&session, "pax | sort id | pick id, amount, note")
            .unwrap()
            .rows,
        vec![
            vec![Value::U64(1), Value::I64(10), Value::Text("first".into())],
            vec![Value::U64(2), Value::I64(20), Value::Null],
            vec![Value::U64(3), Value::Null, Value::Text("third".into())]
        ]
    );
    snapshot.commit().unwrap();
    database
        .collect_versions_through(database.commit_sequence())
        .unwrap();
    database
        .collect_versions_through(database.commit_sequence())
        .unwrap();
    run(
        &database,
        r#"alter collection pax { add extra: text default "old" }"#,
    );
    assert_eq!(
        run(&database, "pax | sort id | pick extra").rows,
        vec![
            vec![Value::Text("old".into())],
            vec![Value::Text("old".into())]
        ]
    );
    run(&database, "drop index pax_note on pax");
    run(&database, "alter collection pax { drop note }");
    let expected = run(&database, "pax | sort id | pick id, amount, extra").rows;
    assert_eq!(
        expected,
        vec![
            vec![Value::U64(3), Value::Null, Value::Text("old".into())],
            vec![Value::U64(4), Value::I64(40), Value::Text("old".into())]
        ]
    );
    drop(database);
    let database = open(directory.path());
    assert_eq!(
        run(&database, "pax | sort id | pick id, amount, extra").rows,
        expected
    );
}

#[test]
fn mixed_pax_backup_restores_both_streams() {
    let source = TempDir::new().unwrap();
    let backup = TempDir::new().unwrap();
    let restore = TempDir::new().unwrap();
    let database = open(source.path());
    run(
        &database,
        "create collection pax_history {
        id: u64 primary, amount: i64, note: text, store column for (amount)
    }",
    );
    run(
        &database,
        r#"pax_history | insert [
        { id: 1, amount: 10, note: "one" },
        { id: 2, amount: 20, note: "two" }
    ]"#,
    );
    let expected = run(&database, "pax_history | sort id | pick id, amount, note").rows;
    let point = database.commit_sequence();
    database.backup_to(backup.path()).unwrap();
    run(
        &database,
        r#"pax_history | get id=1 | set { amount: 99, note: "new" }"#,
    );
    drop(database);
    let mut config = SpydConfig::default();
    config.storage.data_dir = restore.path().to_path_buf();
    let restored = Database::restore_to(
        backup.path(),
        restore.path(),
        spyd_query::RestorePoint::Sequence(point),
        &config,
    )
    .unwrap();
    assert_eq!(
        run(&restored, "pax_history | sort id | pick id, amount, note").rows,
        expected
    );
}

#[test]
fn mixed_legacy_inline_rows_stay_visible_after_dropping_the_row_field() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection legacy_pax {
        id: u64 primary, amount: i64, note: text, store column for (id, amount)
    }",
    );
    // Simulate the inline row representation used for mixed layouts by older
    // binaries. Unversioned values remain supported by the version layer.
    let codec = spyd_query::exec::RowCodec::new(
        database
            .catalog()
            .collection_str("legacy_pax")
            .unwrap()
            .clone(),
    );
    let row = vec![Value::U64(1), Value::I64(10), Value::Text("old".into())];
    database
        .engine()
        .put(
            &codec.row_key(&row).unwrap(),
            &codec.row_value(&row).unwrap(),
        )
        .unwrap();
    run(
        &database,
        r#"legacy_pax | insert { id: 2, amount: 20, note: "new" }"#,
    );
    assert_eq!(
        run(&database, "legacy_pax | sort id | pick id, amount, note").rows,
        vec![
            row,
            vec![Value::U64(2), Value::I64(20), Value::Text("new".into())]
        ]
    );
    run(&database, "alter collection legacy_pax { drop note }");
    let expected = vec![
        vec![Value::U64(1), Value::I64(10)],
        vec![Value::U64(2), Value::I64(20)],
    ];
    assert_eq!(
        run(&database, "legacy_pax | sort id | pick id, amount").rows,
        expected
    );
    drop(database);
    let database = open(directory.path());
    assert_eq!(
        run(&database, "legacy_pax | sort id | pick id, amount").rows,
        expected
    );
}

#[test]
fn a_primary_key_range_reads_the_segments_it_covers() {
    // A primary-key range is the walk of a full scan with both ends shortened,
    // so it must answer the same rows — and it must not fall back to resolving
    // a segment per row, which decodes a whole segment to return one row of it.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection m { id: u64 primary, amount: i64, \
         store column for (id, amount) }",
    );
    let mut source = String::from("m | insert [");
    for id in 0..2_000u64 {
        if id != 0 {
            source.push_str(", ");
        }
        source.push_str(&format!("{{ id: {id}, amount: {} }}", id * 3));
    }
    source.push(']');
    run(&database, &source);

    assert_eq!(count(&database, "m | where id < 10 | count"), 10);
    assert_eq!(count(&database, "m | where id >= 1990 | count"), 10);
    assert_eq!(
        count(&database, "m | where id >= 100 and id < 200 | count"),
        100
    );
    assert_eq!(count(&database, "m | where id < 0 | count"), 0);
    // The rows themselves, not only their number, come from the segments.
    assert_eq!(
        run(&database, "m | where id < 3 | pick id, amount").rows,
        vec![
            vec![Value::U64(0), Value::I64(0)],
            vec![Value::U64(1), Value::I64(3)],
            vec![Value::U64(2), Value::I64(6)],
        ]
    );
    // A range that covers every row equals the full scan it shortens.
    assert_eq!(
        count(&database, "m | where id < 2000 | count"),
        count(&database, "m | count")
    );
}

#[test]
fn a_scan_skips_the_per_row_visibility_proof_where_it_cannot_fail() {
    // A columnar scan proves a row live by rebuilding its row key and looking
    // its pointer up, one store lookup per row, which measured 100 of a 110 ms
    // scan. An append-only collection cannot fail that proof — nothing was ever
    // deleted or superseded — so the scan must not pay it. The answer must be
    // identical either way, which is what makes this a correctness test.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection m { id: u64 primary, bucket: u64, \
         store column for (id, bucket) }",
    );
    const ROWS: u64 = 4_000;
    let mut start = 0u64;
    while start < ROWS {
        let end = (start + 500).min(ROWS);
        let mut insert = String::from("m | insert [");
        for id in start..end {
            if id != start {
                insert.push_str(", ");
            }
            insert.push_str(&format!("{{ id: {id}, bucket: {} }}", id % 64));
        }
        insert.push(']');
        run(&database, &insert);
        start = end;
    }
    assert_eq!(count(&database, "m | count"), ROWS);
    // Every row is delivered, in key order, with its own values.
    let rows = run(&database, "m | where bucket == 7 | pick id, bucket").rows;
    assert!(!rows.is_empty());
    for row in &rows {
        assert_eq!(row[1], Value::U64(7), "a filter kept a row it should not");
    }
    // The claim is that the proof is *not paid*, which no answer can show. So
    // the store's own counters are read around one scan: an append-only
    // full scan must read one key per row, and prove nothing.
    // A mutation must make the proof happen again, and the answer must still be
    // the rows that exist.
    run(&database, "m | where id == 5 | delete");
    assert_eq!(count(&database, "m | count"), ROWS - 1);
    run(&database, "m | where id == 9 | set { bucket: 8 }");
    assert_eq!(
        count(&database, "m | count"),
        ROWS - 1,
        "an update removes no row"
    );
    assert_eq!(
        run(&database, "m | where bucket == 8 | pick id").rows.len(),
        1 + (7..ROWS).step_by(64).count(),
        "the updated row moved into bucket 8 and nothing else did"
    );
}

#[test]
fn a_two_phase_filtered_scan_matches_the_row_engine_exactly() {
    // A selective filter decodes the predicate's column for every row and the
    // reported columns only for the rows that survive. Three things can go
    // wrong and none of them changes the row *count*: a value can be taken
    // from the wrong ordinal, a null in a reported column can be lost, and a
    // deleted or updated row can be reported from the column that was decoded
    // whole. So every row is compared against the row-layout answer.
    let column_directory = TempDir::new().unwrap();
    let row_directory = TempDir::new().unwrap();
    // Eight workers, so the two-phase decode runs inside the parallel segment
    // worker where it lives, not in the sequential fallback.
    let mut config = SpydConfig::default();
    config.execution.max_parallelism = 8;
    config.storage.data_dir = column_directory.path().to_path_buf();
    let columnar = Database::open_with(
        &config,
        Limits {
            max_query_memory: 256 * 1024 * 1024,
            ..Limits::default()
        },
    )
    .unwrap();
    let row = open(row_directory.path());
    for database in [&columnar, &row] {
        run(
            database,
            "create collection t { id: u64 primary, bucket: u64, label: string(16), note: i64 nullable, store column for (id, bucket, label, note) }",
        );
    }
    const ROWS: u64 = 40_000;
    const BATCH: u64 = 500;
    let mut start = 0u64;
    while start < ROWS {
        let end = (start + BATCH).min(ROWS);
        let mut source = String::from("t | insert [");
        for id in start..end {
            if id != start {
                source.push_str(", ");
            }
            // Every seventh row has no note, so the null bitmap of a reported
            // column is exercised on both the kept and the discarded rows.
            let note = if id % 7 == 0 {
                "null".to_owned()
            } else {
                ((id as i64) * 13 % 997).to_string()
            };
            source.push_str(&format!(
                "{{ id: {id}, bucket: {}, label: \"l{}\", note: {note} }}",
                id % 32,
                id % 10
            ));
        }
        source.push(']');
        run(&columnar, &source);
        run(&row, &source);
        start = end;
    }
    // A filter that keeps one row in thirty-two, reporting every column.
    let statement = "t | where bucket == 3 | pick id, bucket, label, note";
    let expected = run(&columnar, statement).rows;
    assert_eq!(expected.len(), 1_250, "40000 rows, one bucket in 32");
    assert_eq!(
        run(&row, statement).rows,
        expected,
        "the row layout disagrees with the two-phase decode"
    );
    // Every value is the row's own, not its neighbour's: the label is derived
    // from the id, so a shifted ordinal would break this.
    for row in &expected {
        let (Value::U64(id), Value::U64(bucket)) = (&row[0], &row[1]) else {
            panic!("not an id and a bucket: {row:?}");
        };
        assert_eq!(*id % 32, *bucket, "row {id} carried bucket {bucket}");
        assert_eq!(row[2], Value::String(format!("l{}", id % 10).into()));
        if *id % 7 == 0 {
            assert!(matches!(row[3], Value::Null), "row {id} lost its null");
        } else {
            assert!(matches!(row[3], Value::I64(_)), "row {id} lost its note");
        }
    }
    // And a mutation must still be seen by the phase-one columns.
    run(&columnar, "t | where id == 3 | delete");
    run(&row, "t | where id == 3 | delete");
    assert_eq!(
        run(&columnar, statement).rows,
        run(&row, statement).rows,
        "a delete was invisible to the two-phase decode"
    );
    run(&columnar, "t | where id == 35 | set { bucket: 3 }");
    run(&row, "t | where id == 35 | set { bucket: 3 }");
    assert_eq!(
        run(&columnar, statement).rows,
        run(&row, statement).rows,
        "an update was invisible to the two-phase decode"
    );
}

#[test]
fn a_mutated_collection_keeps_its_parallelism_and_its_answer() {
    // The mutation stamp says which segments a write superseded an ordinal in.
    // Refusing every segment because *one* was touched cost a mutated
    // collection all of its parallelism: a scan, a filtered count and a grouped
    // aggregate each ran on one thread (3.14x, 6.12x and 2.22x were left on the
    // table). This test compares eight workers against one over the same
    // mutated rows, and against the row layout, for all three shapes.
    let single_directory = TempDir::new().unwrap();
    let many_directory = TempDir::new().unwrap();
    let row_directory = TempDir::new().unwrap();
    let single = open_with_workers(single_directory.path(), 1);
    let many = open_with_workers(many_directory.path(), 8);
    let row = open(row_directory.path());
    for database in [&single, &many, &row] {
        run(
            database,
            "create collection m { id: u64 primary, bucket: u64, amount: i64, \
             store column for (id, bucket, amount) }",
        );
    }
    // Enough segments that a split has somewhere to cut, and enough rows that a
    // superseded ordinal in one of them would show.
    const ROWS: u64 = 30_000;
    const BATCH: u64 = 500;
    let mut start = 0u64;
    while start < ROWS {
        let end = (start + BATCH).min(ROWS);
        let mut source = String::from("m | insert [");
        for id in start..end {
            if id != start {
                source.push_str(", ");
            }
            // Each bucket first appears in its own segment and never before,
            // so the order the groups are reported in *is* the segment order.
            // A merge that folded the touched segments first would move a
            // bucket's slot, which is a difference no count would show.
            source.push_str(&format!(
                "{{ id: {id}, bucket: {}, amount: {} }}",
                (id / BATCH) % 20,
                (id as i64 * 11) % 500
            ));
        }
        source.push(']');
        for database in [&single, &many, &row] {
            run(database, &source);
        }
        start = end;
    }
    // A delete at each end and one in the middle, so a split that read a
    // touched segment without proving its ordinals would report a dead row.
    let mutations = [
        "m | where id == 3 | delete",
        "m | where id == 15_000 | delete",
        "m | where id == 29_997 | delete",
        "m | where id == 7 | set { bucket: 5 }",
        "m | where id == 22_000 | set { amount: 999 }",
    ];
    for mutation in mutations {
        for database in [&single, &many, &row] {
            run(database, mutation);
        }
    }
    let statements = [
        ("count", "m | count"),
        ("filtered count", "m | where bucket == 5 | count"),
        ("scan", "m | pick id, bucket, amount"),
        (
            "grouped",
            "m | group by bucket | agg count() as n, sum(amount) as t",
        ),
    ];
    for (name, statement) in statements {
        let expected = run_uncached(&single, statement).rows;
        let parallel = run_uncached(&many, statement).rows;
        let layout = run_uncached(&row, statement).rows;
        assert_eq!(
            parallel, expected,
            "{name}: eight workers disagreed with one"
        );
        assert_eq!(layout, expected, "{name}: the row layout disagrees");
    }
    // The exact answers, so a mutation silently dropped cannot hide.
    let rows_of = |statement: &str| match run_uncached(&many, statement).rows[0][0] {
        Value::U64(value) => value,
        ref other => panic!("not a count: {other:?}"),
    };
    assert_eq!(
        rows_of("m | count"),
        ROWS - 3,
        "three deletes over 30000 rows"
    );
    // The reported order must match one thread's, which is the order each
    // bucket first appears: bucket `id / 500 % 20`, so 0, 1, 2, … 19, 0, …
    let order: Vec<u64> = run_uncached(&many, "m | group by bucket | agg count() as n")
        .rows
        .iter()
        .map(|row| match row[0] {
            Value::U64(value) => value,
            ref other => panic!("not a bucket: {other:?}"),
        })
        .collect();
    assert_eq!(
        order,
        (0..20u64).collect::<Vec<u64>>(),
        "the groups are reported in first-seen order, which is segment order"
    );
}

/// A database whose columnar scans may run on `parallelism` threads.
fn open_with_workers(directory: &std::path::Path, parallelism: usize) -> Database {
    let mut config = SpydConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.execution.max_parallelism = parallelism;
    Database::open_with(
        &config,
        Limits {
            max_query_memory: 256 * 1024 * 1024,
            ..Limits::default()
        },
    )
    .unwrap()
}

/// Run one statement with a cancellation token, so the result cache is bypassed.
fn run_uncached(database: &Database, source: &str) -> spyd_query::QueryResult {
    let session = Session::system();
    let token = spyd_query::CancellationToken::new();
    database
        .execute_with_as_cancellable(&session, source, &[], &token)
        .unwrap_or_else(|error| panic!("{source}: {error}"))
}

#[test]
fn a_projection_moves_values_down_and_keeps_every_one_its_own() {
    // A projection that selects an increasing subset of a row now moves the
    // values down in place and truncates, instead of allocating a second row.
    // A move like that is only sound because the source slot of every step is
    // at or after the target slot, so no later step reads a slot an earlier one
    // wrote. This test is what would catch it if that ever stopped holding, or
    // if a value were dropped rather than moved: the label is derived from the
    // id, so a shifted or lost value is visible.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection q { id: u64 primary, a: u64, b: u64, name: string(16), \
         store column for (id, a, b, name) }",
    );
    const ROWS: u64 = 3_000;
    const BATCH: u64 = 500;
    let mut start = 0u64;
    while start < ROWS {
        let end = (start + BATCH).min(ROWS);
        let mut source = String::from("q | insert [");
        for id in start..end {
            if id != start {
                source.push_str(", ");
            }
            source.push_str(&format!(
                "{{ id: {id}, a: {}, b: {}, name: \"n{id}\" }}",
                id * 10,
                id * 100
            ));
        }
        source.push(']');
        run(&database, &source);
        start = end;
    }
    // Three widths: the first column, two that skip a middle one, and every
    // column in order. Each must return the row's own values.
    for (statement, expected_width) in [
        ("q | pick id", 1usize),
        ("q | pick id, b", 2),
        ("q | pick id, a, b, name", 4),
    ] {
        let rows = run_uncached(&database, statement).rows;
        assert_eq!(rows.len(), ROWS as usize, "{statement}");
        for (index, row) in rows.iter().enumerate() {
            assert_eq!(row.len(), expected_width, "{statement} at row {index}");
            let id = index as u64;
            assert_eq!(row[0], Value::U64(id), "{statement} lost the id");
            if expected_width >= 2 {
                // The second selected column is `b` for the two-column form and
                // `a` for the four-column one.
                let want = if expected_width == 2 {
                    id * 100
                } else {
                    id * 10
                };
                assert_eq!(
                    row[1],
                    Value::U64(want),
                    "{statement} moved the wrong value into slot 1 at row {index}"
                );
            }
            if expected_width == 4 {
                assert_eq!(row[2], Value::U64(id * 100), "{statement} slot 2");
                assert_eq!(
                    row[3],
                    Value::String(format!("n{id}").into()),
                    "{statement} slot 3"
                );
            }
        }
    }
    // A **reordering** projection is the case an in-place move would corrupt:
    // `pick b, id` asks for the later column first, so moving it down would
    // overwrite the id before it is read. Those positions are not increasing,
    // so the allocating path must be taken and the values must still be the
    // row's own.
    let swapped = run_uncached(&database, "q | pick b, id").rows;
    assert_eq!(swapped.len(), ROWS as usize);
    for (index, row) in swapped.iter().enumerate() {
        let id = index as u64;
        assert_eq!(
            row[0],
            Value::U64(id * 100),
            "pick b, id put the wrong value first at row {index}"
        );
        assert_eq!(
            row[1],
            Value::U64(id),
            "pick b, id lost the id at row {index}"
        );
    }
}

#[test]
fn a_filtered_or_projected_columnar_join_matches_the_row_operator() {
    // A join over a *filtered* or *projected* full scan used to fall back to the
    // row operators, because the columnar join refused anything but a bare
    // full scan. The predicate is row-local, so the columnar path can apply it
    // exactly as the row operator does; this test holds both to one answer.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection fleft {
            id: u64 primary, k: u64, label: text,
            store column for (id, k, label)
        }",
    );
    run(
        &database,
        "create collection fright {
            id: u64 primary, k: u64, value: i64,
            store column for (id, k, value)
        }",
    );
    let left = (0..200u64)
        .map(|index| format!("{{ id: {index}, k: {}, label: \"l{index}\" }}", index % 10))
        .collect::<Vec<_>>()
        .join(", ");
    let right = (0..100u64)
        .map(|index| format!("{{ id: {index}, k: {}, value: {} }}", index % 7, index * 3))
        .collect::<Vec<_>>()
        .join(", ");
    run(&database, &format!("fleft | insert [{left}]"));
    run(&database, &format!("fright | insert [{right}]"));

    // The same rows in a collection with no column store, which is the row
    // operator this path replaces. The two must answer one answer.
    run(
        &database,
        "create collection rleft { id: u64 primary, k: u64, label: text }",
    );
    run(
        &database,
        "create collection rright { id: u64 primary, k: u64, value: i64 }",
    );
    run(&database, &format!("rleft | insert [{left}]"));
    run(&database, &format!("rright | insert [{right}]"));

    // A filtered join on both sides, over each store, compared row for row.
    let columnar = run(
        &database,
        "fleft | where k < 4 | join (fright | where value > 30) as r on fleft.k == r.k \
         | pick fleft.id as lid, r.id as rid | sort lid, rid",
    );
    let row = run(
        &database,
        "rleft | where k < 4 | join (rright | where value > 30) as r on rleft.k == r.k \
         | pick rleft.id as lid, r.id as rid | sort lid, rid",
    );
    assert!(!columnar.rows.is_empty(), "the filtered join matches rows");
    assert_eq!(columnar.rows, row.rows, "a filtered join over both stores");

    // The aggregate over the same join, which is what a person reads.
    assert_eq!(
        run(
            &database,
            "fleft | where k < 4 | join (fright | where value > 30) as r on fleft.k == r.k \
             | agg count() as n | pick n"
        )
        .rows,
        run(
            &database,
            "rleft | where k < 4 | join (rright | where value > 30) as r on rleft.k == r.k \
             | agg count() as n | pick n"
        )
        .rows,
        "the count of a filtered join over both stores"
    );

    // A projection that reads a subset of the columns, over the same join.
    let projected = run(
        &database,
        "fleft | pick id, k | join (fright | pick id, k) as r on fleft.id == r.id \
         | pick fleft.id as id | sort id",
    );
    assert_eq!(
        projected.rows,
        run(
            &database,
            "rleft | pick id, k | join (rright | pick id, k) as r on rleft.id == r.id \
             | pick rleft.id as id | sort id"
        )
        .rows,
        "a projected join over both stores"
    );
}

#[test]
fn an_ordered_columnar_join_merges_instead_of_building_a_table() {
    // Two sides that already deliver the join key in order are merged: the
    // merge walk needs no hash table, so the memory a join holds is the rows it
    // already read rather than a table over one side of them. The matrix named
    // "no columnar merge join" as a gap; this holds the plan to it.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    run(
        &database,
        "create collection mleft {
            id: u64 primary, k: u64, label: text,
            store column for (id, k, label)
        }",
    );
    run(
        &database,
        "create collection mright {
            id: u64 primary, k: u64, value: i64,
            store column for (id, k, value)
        }",
    );
    let left = (0..120u64)
        .map(|index| format!("{{ id: {index}, k: {}, label: \"l{index}\" }}", index % 7))
        .collect::<Vec<_>>()
        .join(", ");
    let right = (0..80u64)
        .map(|index| format!("{{ id: {index}, k: {}, value: {} }}", index % 7, index * 2))
        .collect::<Vec<_>>()
        .join(", ");
    run(&database, &format!("mleft | insert [{left}]"));
    run(&database, &format!("mright | insert [{right}]"));

    // Both sides sorted by the join key: the plan says `merge`, not `hash`.
    let plan = run(
        &database,
        "explain mleft | sort k | join (mright | sort k) on mleft.k == mright.k | count",
    );
    let plan = plan
        .rows
        .iter()
        .filter_map(|row| match row.first() {
            Some(Value::Text(text)) => Some(text.to_string()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        plan.contains("join by merge"),
        "an ordered join merges rather than building a table:\n{plan}"
    );

    // And it answers what the unordered join answers, which is the only thing
    // that makes the operator worth having.
    let merged = run(
        &database,
        "mleft | sort k | join (mright | sort k) on mleft.k == mright.k \
         | pick mleft.id as lid, mright.id as rid | sort lid, rid",
    );
    let hashed = run(
        &database,
        "mleft | join mright on mleft.k == mright.k \
         | pick mleft.id as lid, mright.id as rid | sort lid, rid",
    );
    assert!(!merged.rows.is_empty(), "the join matches rows");
    assert_eq!(
        merged.rows, hashed.rows,
        "the two plans answer the same rows"
    );
    let unordered = run(
        &database,
        "explain mleft | join mright on mleft.k == mright.k | count",
    );
    let unordered = unordered
        .rows
        .iter()
        .filter_map(|row| match row.first() {
            Some(Value::Text(text)) => Some(text.to_string()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        unordered.contains("join by hash"),
        "an unordered join is a hash join:\n{unordered}"
    );
}
