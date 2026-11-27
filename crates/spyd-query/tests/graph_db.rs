//! End-to-end GraphDB integration tests covering:
//! - Persisted bidirectional `IndexKind::Graph` lifecycle (SpydQL/SQL DDL, backfill,
//!   INSERT/UPDATE/DELETE/UPSERT maintenance, reopen persistence, Transaction overlay +
//!   rollback, multi-tenancy, RLS policy fallback, DROP INDEX / DROP COLLECTION, schema refusals)
//! - Hub-and-leaf `EXPLAIN` proof (2,000+ edges) & outgoing/incoming/both directions
//! - Large 2,000-node weighted graph Dijkstra (`BinaryHeap`) & fail-closed negative weight rejection
//! - All 10 SpydQL graph pipeline operators & all 6 SQL Graph TVFs
//! - Property-graph `[EXPLAIN] MATCH` (multi-hop, `*min..max`, incoming, undirected, cycles,
//!   path functions, `DISTINCT`, aggregates, `ORDER BY`/`SKIP`/`LIMIT`, `$1` params,
//!   reverse-anchor `graph_index_in`, RBAC, RLS, multi-tenancy)

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

use spyd_core::SpydError;
use spyd_core::config::{SpydConfig, WalDurability};
use spyd_core::error::QueryError;
use spyd_core::types::datum::Value;
use spyd_query::security::Session;
use spyd_query::{Database, Keyring, Limits, QueryResult};
use tempfile::TempDir;

fn base_config(directory: &Path) -> SpydConfig {
    let mut config = SpydConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.wal.durability = WalDurability::Async;
    config.memtable.max_size_bytes = 8 * 1024 * 1024;
    config.buffer_pool.pool_size_pages = 4096;
    config
}

fn open(directory: &Path) -> Database {
    Database::open_with(
        &base_config(directory),
        Limits {
            max_query_memory: 256 * 1024 * 1024,
            ..Limits::default()
        },
    )
    .unwrap()
}

fn run(db: &Database, stmt: &str) -> QueryResult {
    db.execute(stmt)
        .unwrap_or_else(|e| panic!("statement failed: {e}\nin: {stmt}"))
}

fn run_as(db: &Database, session: &Session, stmt: &str) -> QueryResult {
    db.execute_as(session, stmt)
        .unwrap_or_else(|e| panic!("statement failed: {e}\nin: {stmt}"))
}

fn run_sql(db: &Database, sql: &str) -> QueryResult {
    db.execute_sql(sql)
        .unwrap_or_else(|e| panic!("SQL failed: {e}\nin: {sql}"))
}

fn as_u64(v: &Value) -> u64 {
    match v {
        Value::U64(n) => *n,
        Value::I64(n) if *n >= 0 => *n as u64,
        Value::U32(n) => *n as u64,
        Value::I32(n) if *n >= 0 => *n as u64,
        other => panic!("expected integer value, got {other:?}"),
    }
}

fn as_f64(v: &Value) -> f64 {
    match v {
        Value::F64(f) => *f,
        Value::F32(f) => *f as f64,
        Value::U64(n) => *n as f64,
        Value::I64(n) => *n as f64,
        other => panic!("expected float value, got {other:?}"),
    }
}

fn as_str(v: &Value) -> &str {
    match v {
        Value::Text(s) | Value::String(s) => s.as_ref(),
        other => panic!("expected text value, got {other:?}"),
    }
}

fn explain_text(res: &QueryResult) -> String {
    res.rows
        .iter()
        .flat_map(|r| r.iter())
        .map(|v| match v {
            Value::Text(s) | Value::String(s) => s.as_ref().to_owned(),
            other => format!("{other:?}"),
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn walk_map(res: &QueryResult) -> BTreeMap<u64, u64> {
    res.rows
        .iter()
        .map(|r| (as_u64(&r[0]), as_u64(&r[1])))
        .collect()
}

fn text_col(res: &QueryResult, col: usize) -> Vec<String> {
    res.rows
        .iter()
        .map(|r| as_str(&r[col]).to_owned())
        .collect()
}

#[test]
fn persisted_graph_index_lifecycle_dml_upsert_reopen_tx_and_drop() {
    let dir = TempDir::new().unwrap();
    {
        let db = open(dir.path());
        run(
            &db,
            "create collection edges { id: u64 primary, src: u64, dst: u64, cost: f64 }",
        );
        // Pre-existing rows verify index backfill upon creation.
        run(
            &db,
            "edges | insert [{ id: 1, src: 10, dst: 20, cost: 1.5 }, { id: 2, src: 20, dst: 30, cost: 2.0 }]",
        );
        run(
            &db,
            "create index idx_edges_graph on edges (src, dst, cost) using graph",
        );

        // SQL CREATE INDEX ... USING graph syntax as well.
        run_sql(
            &db,
            "CREATE TABLE sql_edges (id BIGINT PRIMARY KEY, from_node TEXT, to_node TEXT, w DOUBLE PRECISION)",
        );
        run_sql(
            &db,
            "INSERT INTO sql_edges VALUES (1, 'a', 'b', 1.0), (2, 'b', 'c', 2.5)",
        );
        run_sql(
            &db,
            "CREATE INDEX idx_sql_graph ON sql_edges USING graph (from_node, to_node, w)",
        );
        let sql_walk = run_sql(
            &db,
            "SELECT node, hops FROM graph_walk('sql_edges', 'a', 2, 'out') ORDER BY hops, node",
        );
        assert_eq!(sql_walk.rows.len(), 2);
        assert_eq!(as_str(&sql_walk.rows[0][0]), "b");
        assert_eq!(as_str(&sql_walk.rows[1][0]), "c");

        let plan_str = explain_text(&run(&db, "explain edges | walk from 10 3 over src, dst"));
        assert!(
            plan_str.contains("walk (graph index)"),
            "expected persisted graph index in EXPLAIN:\n{plan_str}"
        );

        // Bidirectional check: sink node 30 has zero outgoing edges, yet incoming walk reaches 20 -> 10.
        assert_eq!(
            walk_map(&run(&db, "edges | walk out from 10 3 over src, dst")),
            BTreeMap::from([(20, 1), (30, 2)])
        );
        assert_eq!(
            walk_map(&run(&db, "edges | walk in from 30 3 over src, dst")),
            BTreeMap::from([(20, 1), (10, 2)])
        );

        // INSERT, UPDATE, UPSERT, DELETE maintenance.
        run(&db, "edges | insert { id: 3, src: 30, dst: 40, cost: 0.5 }");
        run(&db, "edges | get id=2 | set { dst: 35 }");
        assert_eq!(
            walk_map(&run(&db, "edges | walk out from 10 4 over src, dst")),
            BTreeMap::from([(20, 1), (35, 2)])
        );

        run(
            &db,
            "edges | upsert on id [{ id: 2, src: 20, dst: 30, cost: 2.0 }, { id: 4, src: 10, dst: 40, cost: 10.0 }]",
        );
        // Shortest weighted path prefers 10->20->30->40 (cost 4.0) over direct 10->40 (cost 10.0).
        let sp = run(
            &db,
            "edges | shortest_path from 10 to 40 over src, dst weight cost",
        );
        assert_eq!(sp.rows.len(), 1);
        assert!((as_f64(&sp.rows[0][3]) - 4.0).abs() < 1e-9);
        assert_eq!(as_u64(&sp.rows[0][4]), 3);

        run(&db, "edges | get id=3 | delete");
        // Now only 10->40 (cost 10.0) reaches 40.
        let sp_after_del = run(
            &db,
            "edges | shortest_path from 10 to 40 over src, dst weight cost",
        );
        assert_eq!(sp_after_del.rows.len(), 1);
        assert!((as_f64(&sp_after_del.rows[0][3]) - 10.0).abs() < 1e-9);
        assert_eq!(as_u64(&sp_after_del.rows[0][4]), 1);

        // Transaction overlay visibility + rollback + commit.
        let sys = Session::system();
        {
            let mut tx = db.begin();
            tx.execute(
                &sys,
                "edges | insert { id: 5, src: 40, dst: 50, cost: 1.0 }",
            )
            .unwrap();
            let inside = tx
                .execute(&sys, "edges | walk out from 10 5 over src, dst")
                .unwrap();
            assert_eq!(walk_map(&inside).get(&50), Some(&2));
            tx.rollback();
        }
        assert!(
            !walk_map(&run(&db, "edges | walk out from 10 5 over src, dst")).contains_key(&50),
            "rolled-back edge must not remain in graph index"
        );
        {
            let mut tx = db.begin();
            tx.execute(
                &sys,
                "edges | insert { id: 6, src: 40, dst: 60, cost: 1.25 }",
            )
            .unwrap();
            tx.commit().unwrap();
        }
        assert_eq!(
            walk_map(&run(&db, "edges | walk out from 10 5 over src, dst")).get(&60),
            Some(&2)
        );
    }

    // Reopen persistence check.
    {
        let db = open(dir.path());
        let plan_str = explain_text(&run(&db, "explain edges | walk from 10 5 over src, dst"));
        assert!(
            plan_str.contains("walk (graph index)"),
            "graph index must persist across reopen:\n{plan_str}"
        );
        assert_eq!(
            walk_map(&run(&db, "edges | walk out from 10 5 over src, dst")),
            BTreeMap::from([(20, 1), (30, 2), (40, 1), (60, 2)])
        );

        // DROP INDEX falls back cleanly to table scan without breaking queries.
        run(&db, "drop index idx_edges_graph on edges");
        let after_drop_explain =
            explain_text(&run(&db, "explain edges | walk from 10 5 over src, dst"));
        assert!(
            !after_drop_explain.contains("walk (graph index)"),
            "dropped graph index should not be planned:\n{after_drop_explain}"
        );
        assert_eq!(
            walk_map(&run(&db, "edges | walk out from 10 5 over src, dst")),
            BTreeMap::from([(20, 1), (30, 2), (40, 1), (60, 2)])
        );

        // Recreate and DROP COLLECTION cleanly.
        run(
            &db,
            "create index idx_edges_rebuilt on edges (src, dst, cost) using graph",
        );
        run(&db, "drop collection edges");
        assert!(db.execute("edges | count").is_err());
    }
}

#[test]
fn graph_index_rejects_unique_encrypted_nocase_and_invalid_types() {
    let dir = TempDir::new().unwrap();
    let keyring_path = dir.path().join("keys.json");
    Keyring::generate().unwrap().save(&keyring_path).unwrap();
    let mut cfg = base_config(dir.path());
    cfg.security.column_encryption_enabled = true;
    cfg.security.master_key_path = Some(keyring_path.display().to_string());
    let db = Database::open(&cfg).unwrap();

    run(
        &db,
        "create collection g_invalid { \
            id: u64 primary, \
            src: u64, \
            dst: u64, \
            weight: f64, \
            bad_flag: bool, \
            bad_text: string(16), \
            sec_col: string(20) encrypted, \
            ci_col: text collation nocase \
        }",
    );

    assert!(
        db.execute("create unique index bad_uniq on g_invalid (src, dst) using graph")
            .is_err(),
        "unique graph index must be rejected"
    );
    assert!(
        db.execute("create index bad_arity_1 on g_invalid (src) using graph")
            .is_err(),
        "1-column graph index must be rejected"
    );
    assert!(
        db.execute("create index bad_dup on g_invalid (src, src) using graph")
            .is_err(),
        "duplicate columns in graph index must be rejected"
    );
    assert!(
        db.execute("create index bad_bool on g_invalid (bad_flag, dst) using graph")
            .is_err(),
        "boolean node type in graph index must be rejected"
    );
    assert!(
        db.execute("create index bad_weight on g_invalid (src, dst, bad_text) using graph")
            .is_err(),
        "non-numeric weight column in graph index must be rejected"
    );
    assert!(
        db.execute("create index bad_enc on g_invalid (sec_col, dst) using graph")
            .is_err(),
        "encrypted column in graph index must be rejected"
    );
    assert!(
        db.execute("create index bad_ci on g_invalid (ci_col, dst) using graph")
            .is_err(),
        "nocase collated column in graph index must be rejected"
    );
}

#[test]
fn graph_index_respects_tenancy_and_rls_policies() {
    let dir = TempDir::new().unwrap();
    {
        let mut cfg = base_config(dir.path());
        cfg.security.multi_tenant_enabled = true;
        let db = Database::open(&cfg).unwrap();
        let sys = Session::system();
        run_as(
            &db,
            &sys,
            "create collection t_edges { id: u64 primary, src: u64, dst: u64 }",
        );
        run_as(
            &db,
            &sys,
            "create index idx_t_edges on t_edges (src, dst) using graph",
        );

        let t1 = Session::system().with_tenant(1);
        let t2 = Session::system().with_tenant(2);
        run_as(
            &db,
            &t1,
            "t_edges | insert [{ id: 1, src: 1, dst: 2 }, { id: 2, src: 2, dst: 3 }]",
        );
        run_as(
            &db,
            &t2,
            "t_edges | insert [{ id: 1, src: 1, dst: 9 }, { id: 2, src: 9, dst: 8 }]",
        );

        assert_eq!(
            walk_map(&run_as(
                &db,
                &t1,
                "t_edges | walk out from 1 4 over src, dst"
            )),
            BTreeMap::from([(2, 1), (3, 2)])
        );
        assert_eq!(
            walk_map(&run_as(
                &db,
                &t2,
                "t_edges | walk out from 1 4 over src, dst"
            )),
            BTreeMap::from([(9, 1), (8, 2)])
        );
    }

    // RLS fallback verification on persisted graph index.
    let rls_dir = TempDir::new().unwrap();
    let db = open(rls_dir.path());
    run(
        &db,
        "create collection sec_edges { id: u64 primary, owner: string(32), src: u64, dst: u64 }",
    );
    run(
        &db,
        "create index idx_sec_edges on sec_edges (src, dst) using graph",
    );
    run(
        &db,
        r#"sec_edges | insert [
            { id: 1, owner: "alice", src: 1, dst: 2 },
            { id: 2, owner: "alice", src: 2, dst: 3 },
            { id: 3, owner: "bob", src: 1, dst: 9 },
            { id: 4, owner: "bob", src: 9, dst: 10 }
        ]"#,
    );
    run(
        &db,
        "create role sec_graph_reader { grant select on collection(sec_edges) }",
    );
    run(
        &db,
        "policy own_sec_edges on sec_edges { filter: session.user == row.owner }",
    );

    let alice = Session::new("alice", ["sec_graph_reader"]);
    let alice_explain = explain_text(&run_as(
        &db,
        &alice,
        "explain sec_edges | walk out from 1 4 over src, dst",
    ));
    assert!(
        !alice_explain.contains("walk (graph index)"),
        "RLS-guarded walk must not bypass policy via raw graph index:\n{alice_explain}"
    );
    assert_eq!(
        walk_map(&run_as(
            &db,
            &alice,
            "sec_edges | walk out from 1 4 over src, dst"
        )),
        BTreeMap::from([(2, 1), (3, 2)])
    );
}

#[test]
fn hub_and_leaf_explain_proof_and_2000_node_dijkstra_and_negative_weight_rejection() {
    let dir = TempDir::new().unwrap();
    let db = open(dir.path());

    // 1. Hub-and-leaf graph (2,005 edges) + sink chain (1005 -> 9000 -> 9001 where 9001 has 0 outgoing edges).
    run(
        &db,
        "create collection hub_edges { id: u64 primary, src: u64, dst: u64, cost: f64 }",
    );
    let mut rows_json = Vec::with_capacity(2007);
    let mut id_seq = 1u64;
    for leaf in 1000u64..3005u64 {
        rows_json.push(format!(
            "{{ id: {id_seq}, src: 1, dst: {leaf}, cost: 1.0 }}"
        ));
        id_seq += 1;
    }
    rows_json.push(format!(
        "{{ id: {id_seq}, src: 1005, dst: 9000, cost: 2.0 }}"
    ));
    id_seq += 1;
    rows_json.push(format!(
        "{{ id: {id_seq}, src: 9000, dst: 9001, cost: 3.0 }}"
    ));
    run(
        &db,
        &format!("hub_edges | insert [{}]", rows_json.join(", ")),
    );
    run(
        &db,
        "create index idx_hub on hub_edges (src, dst, cost) using graph",
    );

    let explain_walk = explain_text(&run(
        &db,
        "explain hub_edges | walk out from 1 1 over src, dst",
    ));
    assert!(
        explain_walk.contains("walk (graph index)"),
        "expected `walk (graph index)`:\n{explain_walk}"
    );
    let explain_sp = explain_text(&run(
        &db,
        "explain hub_edges | shortest_path from 1 to 9001 over src, dst weight cost",
    ));
    assert!(
        explain_sp.contains("shortest_path (graph index)"),
        "expected `shortest_path (graph index)`:\n{explain_sp}"
    );

    let out_1 = walk_map(&run(&db, "hub_edges | walk out from 1 1 over src, dst"));
    assert_eq!(out_1.len(), 2005); // 2005 leaves@1

    // Reverse walk from sink node 9001 (0 outgoing edges!) walks cleanly backwards along DIR_IN.
    assert_eq!(
        walk_map(&run(&db, "hub_edges | walk in from 9001 3 over src, dst")),
        BTreeMap::from([(9000, 1), (1005, 2), (1, 3)])
    );
    // Undirected both-direction walk from intermediate node 1005 sees parent 1 and child 9000.
    assert_eq!(
        walk_map(&run(&db, "hub_edges | walk both from 1005 1 over src, dst")),
        BTreeMap::from([(1, 1), (9000, 1)])
    );

    // 2. Large 2,000-node weighted graph within default hop budget (40 layers x 50 width = 2,000 nodes).
    run(
        &db,
        "create collection big_weighted { id: u64 primary, src: u64, dst: u64, cost: f64 }",
    );
    let mut big_rows = Vec::new();
    let mut bid = 1u64;
    // Construct 40 layers x 50 nodes = 2000 nodes (1..=2000).
    for layer in 0u64..39 {
        let cur_base = layer * 50 + 1;
        let next_base = (layer + 1) * 50 + 1;
        // Spine path (offset 0): heavy edge cost 5.0 per hop -> 39 * 5 = 195.0 total.
        big_rows.push(format!(
            "{{ id: {bid}, src: {cur_base}, dst: {next_base}, cost: 5.0 }}"
        ));
        bid += 1;
        // Alternate path (offset 1): light edge cost 1.0 per hop -> plus fanout across 49 siblings.
        for off in 1u64..50 {
            let u = cur_base + off;
            let v = next_base + off;
            big_rows.push(format!("{{ id: {bid}, src: {u}, dst: {v}, cost: 1.0 }}"));
            bid += 1;
        }
        if layer == 0 {
            // Entry from node 1 to cheaper lane offset 1 (1 -> 52, cost 1.0).
            big_rows.push(format!(
                "{{ id: {bid}, src: 1, dst: {}, cost: 1.0 }}",
                next_base + 1
            ));
            bid += 1;
        }
        if layer == 38 {
            // Rejoin from cheaper lane back to node 2000 (node 1952 -> 2000, cost 1.0) vs direct 1951 -> 1951_next(=1951)+0? wait last node is 39*50+1 = 1951, let target be 2000 via 1951->2000 cost 1.0 & 1952->2000 cost 0.5
            let sink_src_expensive = next_base;
            let cur_cheap = cur_base + 1;
            big_rows.push(format!(
                "{{ id: {bid}, src: {sink_src_expensive}, dst: 2000, cost: 2.0 }}"
            ));
            bid += 1;
            big_rows.push(format!(
                "{{ id: {bid}, src: {cur_cheap}, dst: 2000, cost: 0.5 }}"
            ));
            bid += 1;
        }
    }
    for chunk in big_rows.chunks(500) {
        run(
            &db,
            &format!("big_weighted | insert [{}]", chunk.join(", ")),
        );
    }
    run(
        &db,
        "create index idx_big_weighted on big_weighted (src, dst, cost) using graph",
    );
    // Shortest path 1 -> 2000 should follow cheap offset-1 lane: 1 -> 52 (1.0) + 37*1.0 -> 1902 -> 2000 (0.5) = 38.5!
    let sp_big = run(
        &db,
        "big_weighted | shortest_path from 1 to 2000 over src, dst weight cost",
    );
    assert_eq!(sp_big.rows.len(), 1);
    let cost = as_f64(&sp_big.rows[0][3]);
    assert!(
        (cost - 38.5).abs() < 1e-6,
        "expected Dijkstra optimal cost 38.5 over 2,000-node graph, got {cost}"
    );
    assert_eq!(as_u64(&sp_big.rows[0][4]), 39);

    // 3. Configurable graph hop/visit bounds enforcement.
    let bounded_dir = TempDir::new().unwrap();
    let bounded_db = Database::open_with(
        &base_config(bounded_dir.path()),
        Limits {
            max_graph_hops: 2,
            max_graph_visited: 100,
            ..Limits::default()
        },
    )
    .unwrap();
    run(
        &bounded_db,
        "create collection line_edges { id: u64 primary, src: u64, dst: u64 }",
    );
    run(
        &bounded_db,
        "line_edges | insert [{ id: 1, src: 1, dst: 2 }, { id: 2, src: 2, dst: 3 }, { id: 3, src: 3, dst: 4 }]",
    );
    let limited_err = bounded_db
        .execute("line_edges | walk out from 1 5 over src, dst")
        .unwrap_err()
        .to_string();
    assert!(
        limited_err.contains("hop")
            || limited_err.contains("limit")
            || limited_err.contains("exceed"),
        "expected configured max_graph_hops rejection, got: {limited_err}"
    );

    // 4. Fail-closed rejection on negative edge weight.
    run(
        &db,
        "create collection neg_edges { id: u64 primary, src: u64, dst: u64, cost: f64 }",
    );
    run(
        &db,
        "neg_edges | insert [{ id: 1, src: 1, dst: 2, cost: 2.0 }, { id: 2, src: 2, dst: 3, cost: -1.5 }]",
    );
    let neg_err = db
        .execute("neg_edges | shortest_path from 1 to 3 over src, dst weight cost")
        .unwrap_err()
        .to_string();
    assert!(
        neg_err.contains("negative") || neg_err.contains("weight"),
        "expected negative-weight rejection, got: {neg_err}"
    );
}

#[test]
fn all_ten_spydql_operators_and_all_six_sql_graph_tvfs() {
    let dir = TempDir::new().unwrap();
    let db = open(dir.path());
    run(
        &db,
        "create collection g_edges { id: u64 primary, src: u64, dst: u64, w: f64 }",
    );
    run(
        &db,
        "g_edges | insert [
            { id: 1, src: 1, dst: 2, w: 1.0 },
            { id: 2, src: 2, dst: 3, w: 1.0 },
            { id: 3, src: 3, dst: 1, w: 1.0 },
            { id: 4, src: 3, dst: 4, w: 2.0 },
            { id: 5, src: 4, dst: 5, w: 1.0 },
            { id: 6, src: 5, dst: 6, w: 1.0 },
            { id: 7, src: 6, dst: 4, w: 1.0 },
            { id: 8, src: 10, dst: 11, w: 1.0 }
        ]",
    );
    run(
        &db,
        "create index idx_g_edges on g_edges (src, dst, w) using graph",
    );

    // All 10 SpydQL graph pipeline operators:
    let op_walk = walk_map(&run(&db, "g_edges | walk out from 1 5 over src, dst"));
    assert_eq!(
        op_walk.keys().copied().collect::<Vec<_>>(),
        vec![2, 3, 4, 5, 6]
    );

    let op_sp = run(
        &db,
        "g_edges | shortest_path from 1 to 5 over src, dst weight w",
    );
    assert_eq!(op_sp.rows.len(), 1);
    assert!((as_f64(&op_sp.rows[0][3]) - 5.0).abs() < 1e-9);

    let op_deg = run(&db, "g_edges | graph_degree for 3 over src, dst");
    assert_eq!(op_deg.rows.len(), 1);
    assert_eq!(as_u64(&op_deg.rows[0][0]), 3);
    assert_eq!(as_u64(&op_deg.rows[0][1]), 1); // in_degree
    assert_eq!(as_u64(&op_deg.rows[0][2]), 2); // out_degree
    assert_eq!(as_u64(&op_deg.rows[0][3]), 3); // total degree

    let op_pr = run(
        &db,
        "g_edges | pagerank damping 0.85 iterations 30 over src, dst",
    );
    assert_eq!(op_pr.rows.len(), 8);
    let pr_sum: f64 = op_pr.rows.iter().map(|r| as_f64(&r[1])).sum();
    assert!((pr_sum - 1.0).abs() < 0.05, "pagerank sum={pr_sum}");

    let op_comp = run(&db, "g_edges | components over src, dst");
    assert_eq!(op_comp.rows.len(), 8);
    let comp_ids: BTreeSet<u64> = op_comp.rows.iter().map(|r| as_u64(&r[1])).collect();
    assert_eq!(comp_ids.len(), 2); // {1..6} and {10, 11}

    let op_scc = run(&db, "g_edges | strongly_connected_components over src, dst");
    assert_eq!(op_scc.rows.len(), 8);
    let mut scc_map = BTreeMap::new();
    for r in &op_scc.rows {
        scc_map.insert(as_u64(&r[0]), as_u64(&r[1]));
    }
    assert_eq!(scc_map[&1], scc_map[&2]);
    assert_eq!(scc_map[&2], scc_map[&3]);
    assert_eq!(scc_map[&4], scc_map[&5]);
    assert_eq!(scc_map[&5], scc_map[&6]);
    assert_ne!(scc_map[&1], scc_map[&4]);
    assert_ne!(scc_map[&10], scc_map[&11]);

    let op_comm = run(
        &db,
        "g_edges | graph_communities iterations 10 over src, dst",
    );
    assert_eq!(op_comm.rows.len(), 8);

    let op_btw = run(
        &db,
        "g_edges | graph_betweenness normalized true over src, dst",
    );
    let mut btw_map = BTreeMap::new();
    for r in &op_btw.rows {
        btw_map.insert(as_u64(&r[0]), as_f64(&r[1]));
    }
    // Bridge nodes 3 and 4 must have strictly higher betweenness than isolated node 10.
    assert!(btw_map[&3] > btw_map[&10]);
    assert!(btw_map[&4] > btw_map[&10]);

    let op_close = run(&db, "g_edges | graph_closeness over src, dst");
    assert_eq!(op_close.rows.len(), 8);

    let op_tri = run(&db, "g_edges | graph_triangles over src, dst");
    let mut tri_map = BTreeMap::new();
    for r in &op_tri.rows {
        tri_map.insert(as_u64(&r[0]), as_u64(&r[1]));
    }
    assert_eq!(tri_map[&1], 1);
    assert_eq!(tri_map[&3], 1);
    assert_eq!(tri_map[&4], 1);
    assert_eq!(tri_map[&10], 0);

    // All 6 SQL Graph TVFs:
    let sql_w = walk_map(&run_sql(
        &db,
        "SELECT node, hops FROM graph_walk('g_edges', 1, 2, 'out', 'src', 'dst') ORDER BY node",
    ));
    assert_eq!(sql_w, BTreeMap::from([(2, 1), (3, 2)]));

    let sql_sp = run_sql(
        &db,
        "SELECT start, target, cost, hops FROM graph_shortest_path('g_edges', 1, 5, 10, 'out')",
    );
    assert_eq!(sql_sp.rows.len(), 1);
    assert!((as_f64(&sql_sp.rows[0][2]) - 5.0).abs() < 1e-9);
    assert_eq!(as_u64(&sql_sp.rows[0][3]), 4);

    let sql_deg = run_sql(
        &db,
        "SELECT node, in_degree, out_degree, degree FROM graph_degree('g_edges') WHERE node = 3",
    );
    assert_eq!(sql_deg.rows.len(), 1);
    assert_eq!(as_u64(&sql_deg.rows[0][3]), 3);

    let sql_pr = run_sql(
        &db,
        "SELECT node, rank FROM graph_pagerank('g_edges', 0.85) ORDER BY rank DESC",
    );
    assert_eq!(sql_pr.rows.len(), 8);

    let sql_comp = run_sql(
        &db,
        "SELECT DISTINCT component FROM graph_components('g_edges')",
    );
    assert_eq!(sql_comp.rows.len(), 2);

    let sql_scc = run_sql(&db, "SELECT DISTINCT component FROM graph_scc('g_edges')");
    assert_eq!(sql_scc.rows.len(), 4); // {1,2,3}, {4,5,6}, {10}, {11}
}

#[test]
fn property_graph_match_and_explain_rbac_rls_and_tenancy() {
    let dir = TempDir::new().unwrap();
    {
        let db = open(dir.path());
        run(
            &db,
            "create collection People { id: u64 primary, name: string(64), city: string(64), secret: string(64) }",
        );
        run(&db, "create index idx_people_city on People (city)");
        run(
            &db,
            "create collection Knows { id: u64 primary, from_id: u64, to_id: u64, since: u64, weight: f64 }",
        );
        run(
            &db,
            "create index idx_knows on Knows (from_id, to_id, weight) using graph",
        );

        run(
            &db,
            r#"People | insert [
                { id: 1, name: "Alice", city: "NYC", secret: "s1" },
                { id: 2, name: "Bob", city: "SFO", secret: "s2" },
                { id: 3, name: "Carol", city: "LON", secret: "s3" },
                { id: 4, name: "Dave", city: "NYC", secret: "s4" },
                { id: 5, name: "Eve", city: "TYO", secret: "s5" }
            ]"#,
        );
        // 1->2->3->1 (triangle), 2->4, 4->5
        run(
            &db,
            "Knows | insert [
                { id: 1, from_id: 1, to_id: 2, since: 2018, weight: 1.0 },
                { id: 2, from_id: 2, to_id: 3, since: 2021, weight: 2.0 },
                { id: 3, from_id: 3, to_id: 1, since: 2022, weight: 3.0 },
                { id: 4, from_id: 2, to_id: 4, since: 2023, weight: 1.5 },
                { id: 5, from_id: 4, to_id: 5, since: 2024, weight: 2.5 }
            ]",
        );

        // Multi-hop pattern.
        let r_multi = run(
            &db,
            "MATCH (a:People {id: 1})-[:Knows]->(b:People)-[:Knows]->(c:People) RETURN b.name, c.name ORDER BY c.name",
        );
        assert_eq!(text_col(&r_multi, 1), vec!["Carol", "Dave"]);

        // Variable-length path + length(p), hops(e), nodes(p).
        let r_var = run(
            &db,
            "MATCH p = (a:People {id: 1})-[e:Knows*1..3]->(b:People) WHERE b.id != 1 RETURN b.name, length(p) AS len, hops(e) AS eh, nodes(p) AS np ORDER BY length(p), b.name",
        );
        let names = text_col(&r_var, 0);
        assert_eq!(names, vec!["Bob", "Carol", "Dave", "Eve"]);
        assert_eq!(as_u64(&r_var.rows[0][1]), 1);
        assert_eq!(as_u64(&r_var.rows[0][2]), 1);
        assert_eq!(
            r_var.rows[0][3],
            Value::Array(vec![Value::U64(1), Value::U64(2)].into())
        );

        // Incoming direction `<-[...]-`.
        let r_in = run(
            &db,
            "MATCH (dst:People {id: 4})<-[:Knows]-(src:People) RETURN src.name",
        );
        assert_eq!(text_col(&r_in, 0), vec!["Bob"]);

        // Undirected `-[]-` and bare `--` (auto-resolves single graph-indexed collection `Knows`).
        let r_undir = run(
            &db,
            "MATCH (a:People {id: 1})-[:Knows]-(b:People) RETURN DISTINCT b.name ORDER BY b.name",
        );
        assert_eq!(text_col(&r_undir, 0), vec!["Bob", "Carol"]);
        let r_bare = run(
            &db,
            "MATCH (a:People {id: 2})--(b:People) RETURN DISTINCT b.name ORDER BY b.name",
        );
        assert_eq!(text_col(&r_bare, 0), vec!["Alice", "Carol", "Dave"]);

        // Triangle / cycle closure.
        let r_tri = run(
            &db,
            "MATCH (a:People)-[:Knows]->(b:People)-[:Knows]->(c:People)-[:Knows]->(a) WHERE a.id < b.id AND b.id < c.id RETURN a.name, b.name, c.name",
        );
        assert_eq!(r_tri.rows.len(), 1);
        assert_eq!(
            vec![
                as_str(&r_tri.rows[0][0]),
                as_str(&r_tri.rows[0][1]),
                as_str(&r_tri.rows[0][2])
            ],
            vec!["Alice", "Bob", "Carol"]
        );

        // Aggregates + ORDER BY + SKIP + LIMIT.
        let r_agg = run(
            &db,
            "MATCH (a:People)-[e:Knows]->(b:People) RETURN a.name, count(*) AS deg, sum(e.weight) AS tw ORDER BY count(*) DESC, a.name SKIP 1 LIMIT 2",
        );
        // Counts: Bob=2, Alice=1, Carol=1, Dave=1 -> skip Bob -> Alice, Carol!
        assert_eq!(text_col(&r_agg, 0), vec!["Alice", "Carol"]);
        assert_eq!(as_u64(&r_agg.rows[0][1]), 1);

        // Parameterized `$1` predicate via execute_with.
        let r_param = db
            .execute_with(
                "MATCH (a:People)-[e:Knows]->(b:People) WHERE a.city = $1 RETURN b.name ORDER BY b.name",
                &[Value::String(Arc::from("SFO"))],
            )
            .unwrap();
        assert_eq!(text_col(&r_param, 0), vec!["Carol", "Dave"]);

        // EXPLAIN MATCH: forward pk_lookup -> graph_index_out.
        let ex_fwd = run(
            &db,
            "EXPLAIN MATCH (a:People {id: 1})-[:Knows]->(b:People) RETURN b.name",
        );
        assert_eq!(as_str(&ex_fwd.rows[0][3]), "-");
        assert_eq!(as_str(&ex_fwd.rows[0][4]), "pk_lookup");
        assert_eq!(as_str(&ex_fwd.rows[1][3]), "out");
        assert_eq!(as_str(&ex_fwd.rows[1][4]), "graph_index_out");

        // EXPLAIN MATCH reverse anchor: target `b` has PK constraint, source `a` does not -> reverse onto `graph_index_in`.
        let ex_rev = run(
            &db,
            "EXPLAIN MATCH (a:People)-[:Knows]->(b:People {id: 4}) RETURN a.name",
        );
        assert_eq!(as_str(&ex_rev.rows[0][1]), "anchor (b)");
        assert_eq!(as_str(&ex_rev.rows[0][4]), "pk_lookup");
        assert_eq!(as_str(&ex_rev.rows[1][4]), "graph_index_in");

        // EXPLAIN MATCH indexed reverse anchor on secondary index `(city)`.
        let ex_city = run(
            &db,
            "EXPLAIN MATCH (a:People)-[:Knows]->(b:People {city: 'NYC'}) RETURN a.name",
        );
        assert_eq!(as_str(&ex_city.rows[0][1]), "anchor (b)");
        assert_eq!(as_str(&ex_city.rows[0][4]), "index_seek");
        assert_eq!(as_str(&ex_city.rows[1][4]), "graph_index_in");

        // Field-level and collection-level RBAC on MATCH.
        run(
            &db,
            "create role limited_match { grant select(id, name) on collection(People) grant select(from_id, to_id) on collection(Knows) }",
        );
        run(
            &db,
            "create role people_only { grant select(id, name) on collection(People) }",
        );
        let limited = Session::new("u_lim", ["limited_match"]);
        let ok_rbac = run_as(
            &db,
            &limited,
            "MATCH (a:People {id: 1})-[:Knows]->(b:People) RETURN a.name, b.name",
        );
        assert_eq!(ok_rbac.rows.len(), 1);

        let err_secret = db
            .execute_as(
                &limited,
                "MATCH (a:People {id: 1})-[:Knows]->(b:People) RETURN a.secret",
            )
            .unwrap_err();
        assert!(
            matches!(
                err_secret,
                SpydError::Query(QueryError::PermissionDenied(_))
            ),
            "expected PermissionDenied for ungranted node field, got {err_secret:?}"
        );

        let err_edge_field = db
            .execute_as(
                &limited,
                "MATCH (a:People {id: 1})-[e:Knows]->(b:People) RETURN e.since",
            )
            .unwrap_err();
        assert!(
            matches!(
                err_edge_field,
                SpydError::Query(QueryError::PermissionDenied(_))
            ),
            "expected PermissionDenied for ungranted edge field, got {err_edge_field:?}"
        );

        let no_edges_sess = Session::new("u_no_edges", ["people_only"]);
        assert!(
            matches!(
                db.execute_as(
                    &no_edges_sess,
                    "MATCH (a:People)-[:Knows]->(b:People) RETURN a.name"
                )
                .unwrap_err(),
                SpydError::Query(QueryError::PermissionDenied(_))
            ),
            "expected PermissionDenied without Knows privilege"
        );

        // RLS policy on edge collection forces `edge_scan` and hides policy-denied edges.
        run(
            &db,
            "create role recent_reader { grant select on collection(People) grant select on collection(Knows) }",
        );
        run(
            &db,
            "policy recent_only on Knows { filter: row.since >= 2020 }",
        );
        let rls_sess = Session::new("u_rls", ["recent_reader"]);
        let ex_rls = run_as(
            &db,
            &rls_sess,
            "EXPLAIN MATCH (a:People {id: 1})-[:Knows]->(b:People) RETURN b.name",
        );
        assert_eq!(as_str(&ex_rls.rows[1][4]), "edge_scan");
        let r_rls = run_as(
            &db,
            &rls_sess,
            "MATCH (a:People {id: 1})-[:Knows]->(b:People) RETURN b.name",
        );
        // Edge 1->2 has `since: 2018`, so it is filtered out by RLS.
        assert!(r_rls.rows.is_empty());
    }

    // Multi-tenant isolation for MATCH.
    let mt_dir = TempDir::new().unwrap();
    let mut cfg = base_config(mt_dir.path());
    cfg.security.multi_tenant_enabled = true;
    let db = Database::open(&cfg).unwrap();
    let sys = Session::system();
    run_as(
        &db,
        &sys,
        "create collection MtNodes { id: u64 primary, label: string(32) }",
    );
    run_as(
        &db,
        &sys,
        "create collection MtEdges { id: u64 primary, from_id: u64, to_id: u64 }",
    );
    run_as(
        &db,
        &sys,
        "create index idx_mt_edges on MtEdges (from_id, to_id) using graph",
    );

    let t1 = Session::system().with_tenant(10);
    let t2 = Session::system().with_tenant(20);
    run_as(
        &db,
        &t1,
        r#"MtNodes | insert [{ id: 1, label: "T1-A" }, { id: 2, label: "T1-B" }]"#,
    );
    run_as(&db, &t1, "MtEdges | insert { id: 1, from_id: 1, to_id: 2 }");
    run_as(
        &db,
        &t2,
        r#"MtNodes | insert [{ id: 1, label: "T2-X" }, { id: 2, label: "T2-Y" }]"#,
    );
    run_as(&db, &t2, "MtEdges | insert { id: 1, from_id: 1, to_id: 2 }");

    assert_eq!(
        text_col(
            &run_as(
                &db,
                &t1,
                "MATCH (a:MtNodes {id: 1})-[:MtEdges]->(b:MtNodes) RETURN b.label"
            ),
            0
        ),
        vec!["T1-B"]
    );
    assert_eq!(
        text_col(
            &run_as(
                &db,
                &t2,
                "MATCH (a:MtNodes {id: 1})-[:MtEdges]->(b:MtNodes) RETURN b.label"
            ),
            0
        ),
        vec!["T2-Y"]
    );
}
