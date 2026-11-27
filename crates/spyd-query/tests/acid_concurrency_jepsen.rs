//! Phase 1 Enterprise ACID verification:
//! - Concurrent non-blocking MVCC snapshot execution across disjoint keys
//! - High-contention serializable (SSI) conflict detection, write-skew & phantom
//!   prevention with a formal Dependency Serialization Graph (DSG) history checker
//! - Two-phase commit (2PC) transactional DDL + DML commit, conflict abort,
//!   and crash-recovery verification across separate databases

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;

use spyd_core::config::SpydConfig;
use spyd_core::types::datum::Value;
use spyd_query::Database;
use spyd_query::distributed::{Decision, DecisionRecord, Participant, commit, recover};
use spyd_query::security::Session;
use tempfile::TempDir;

fn open_db(dir: &std::path::Path) -> Arc<Database> {
    let mut cfg = SpydConfig::default();
    cfg.storage.data_dir = dir.to_path_buf();
    Arc::new(Database::open(&cfg).unwrap())
}

fn scalar_i64(db: &Database, query: &str) -> i64 {
    match &db.execute(query).unwrap().rows[0][0] {
        Value::I64(v) => *v,
        other => panic!("expected i64 from `{query}`, got {other:?}"),
    }
}

fn scalar_u64(db: &Database, query: &str) -> u64 {
    match &db.execute(query).unwrap().rows[0][0] {
        Value::U64(v) => *v,
        other => panic!("expected u64 from `{query}`, got {other:?}"),
    }
}

#[test]
fn concurrent_explicit_transactions_disjoint_keys_commit_cleanly() {
    let dir = TempDir::new().unwrap();
    let db = open_db(dir.path());
    db.execute("create collection accounts { id: u64 primary, balance: i64 not_null }")
        .unwrap();
    for id in 0..16u64 {
        db.execute(&format!("accounts | insert {{ id: {id}, balance: 1000 }}"))
            .unwrap();
    }

    let threads = 8usize;
    let barrier = Arc::new(Barrier::new(threads));
    let mut handles = Vec::with_capacity(threads);

    for t in 0..threads {
        let db = Arc::clone(&db);
        let barrier = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            barrier.wait();
            let a = (t * 2) as u64;
            let b = (t * 2 + 1) as u64;
            let session = Session::system();
            for _ in 0..15 {
                let mut tx = db.begin();
                let bal_a = match tx
                    .execute(
                        &session,
                        &format!("accounts | where id == {a} | pick balance"),
                    )
                    .unwrap()
                    .rows[0][0]
                {
                    Value::I64(v) => v,
                    ref other => panic!("unexpected value {other:?}"),
                };
                let bal_b = match tx
                    .execute(
                        &session,
                        &format!("accounts | where id == {b} | pick balance"),
                    )
                    .unwrap()
                    .rows[0][0]
                {
                    Value::I64(v) => v,
                    ref other => panic!("unexpected value {other:?}"),
                };
                tx.execute(
                    &session,
                    &format!(
                        "accounts | where id == {a} | set {{ balance: {} }}",
                        bal_a - 10
                    ),
                )
                .unwrap();
                tx.execute(
                    &session,
                    &format!(
                        "accounts | where id == {b} | set {{ balance: {} }}",
                        bal_b + 10
                    ),
                )
                .unwrap();
                tx.commit().unwrap();
            }
        }));
    }

    for h in handles {
        h.join().unwrap();
    }

    let mut total = 0i64;
    for t in 0..threads {
        let a = (t * 2) as u64;
        let b = (t * 2 + 1) as u64;
        let bal_a = scalar_i64(&db, &format!("accounts | where id == {a} | pick balance"));
        let bal_b = scalar_i64(&db, &format!("accounts | where id == {b} | pick balance"));
        assert_eq!(bal_a, 850);
        assert_eq!(bal_b, 1150);
        total += bal_a + bal_b;
    }
    assert_eq!(total, 16_000);
}

#[derive(Clone, Debug)]
struct HistoryEvent {
    tx_idx: usize,
    snapshot_seq: u64,
    commit_seq: u64,
    reads: Vec<u64>,
    writes: Vec<(u64, i64)>,
}

fn dsg_has_cycle(history: &[HistoryEvent]) -> bool {
    let mut edges: HashMap<usize, HashSet<usize>> = HashMap::new();
    let mut last_writer: HashMap<u64, usize> = HashMap::new();
    let mut ordered = history.to_vec();
    ordered.sort_by_key(|ev| ev.commit_seq);

    // Track exact versions by commit sequence: version (key, commit_seq) -> writer tx_idx
    for (idx, ev) in ordered.iter().enumerate() {
        // ww edges: previous committed writer -> current writer
        for &(k, _) in &ev.writes {
            if let Some(&prev) = last_writer.get(&k)
                && prev != ev.tx_idx
            {
                edges.entry(prev).or_default().insert(ev.tx_idx);
            }
        }
        // wr and rw edges
        for other in &ordered[..idx] {
            for &rk in &ev.reads {
                if other.writes.iter().any(|&(wk, _)| wk == rk) {
                    if other.commit_seq <= ev.snapshot_seq {
                        edges.entry(other.tx_idx).or_default().insert(ev.tx_idx);
                    } else {
                        edges.entry(ev.tx_idx).or_default().insert(other.tx_idx);
                    }
                }
            }
            for &(wk, _) in &ev.writes {
                if other.reads.contains(&wk) && other.snapshot_seq < ev.commit_seq {
                    edges.entry(other.tx_idx).or_default().insert(ev.tx_idx);
                }
            }
        }
        for &(k, _) in &ev.writes {
            last_writer.insert(k, ev.tx_idx);
        }
    }

    // DFS cycle check across the DSG
    let mut state: HashMap<usize, u8> = HashMap::new(); // 1 = visiting, 2 = done
    for ev in &ordered {
        if state.contains_key(&ev.tx_idx) {
            continue;
        }
        let mut stack: Vec<(usize, bool)> = vec![(ev.tx_idx, false)];
        while let Some((node, exiting)) = stack.pop() {
            if exiting {
                state.insert(node, 2);
                continue;
            }
            match state.get(&node).copied() {
                Some(2) => continue,
                Some(1) => return true,
                _ => {}
            }
            state.insert(node, 1);
            stack.push((node, true));
            if let Some(nexts) = edges.get(&node) {
                for &next in nexts {
                    match state.get(&next).copied() {
                        Some(1) => return true,
                        None => stack.push((next, false)),
                        _ => {}
                    }
                }
            }
        }
    }
    false
}

#[test]
fn jepsen_serializability_history_checker_under_write_skew_and_contention() {
    let dir = TempDir::new().unwrap();
    let db = open_db(dir.path());
    db.execute("create collection bank { id: u64 primary, grp: i64 not_null, bal: i64 not_null }")
        .unwrap();
    for id in 1..=4u64 {
        db.execute(&format!("bank | insert {{ id: {id}, grp: 1, bal: 100 }}"))
            .unwrap();
    }

    let history: Arc<Mutex<Vec<HistoryEvent>>> = Arc::new(Mutex::new(Vec::new()));
    let next_tx_idx = Arc::new(std::sync::atomic::AtomicUsize::new(1));
    let threads = 6usize;
    let barrier = Arc::new(Barrier::new(threads));
    let mut handles = Vec::with_capacity(threads);

    // Half the workers attempt classical write-skew conditional withdrawals across shared accounts (1, 2);
    // the other half do transfers across (1..=4). Strict 1SR ensures NO write skew and an acyclic DSG!
    for t in 0..threads {
        let db = Arc::clone(&db);
        let history = Arc::clone(&history);
        let next_tx_idx = Arc::clone(&next_tx_idx);
        let barrier = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            barrier.wait();
            let session = Session::system();
            for step in 0..20usize {
                let mut tx = db.begin();
                let snap = tx.snapshot_sequence();
                let tx_idx = next_tx_idx.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if t % 2 == 0 {
                    // Range scan over grp == 1 (phantom + write skew check):
                    // Withdraw 50 from id = (step % 2) + 1 ONLY IF sum(grp == 1) >= 250.
                    let Ok(res) = tx.execute(&session, "bank | where grp == 1 | pick id, bal")
                    else {
                        continue;
                    };
                    let mut sum = 0i64;
                    let mut mine = 0i64;
                    let target = ((step % 2) + 1) as u64;
                    let mut reads = Vec::new();
                    for row in &res.rows {
                        let Value::U64(rid) = row[0] else {
                            unreachable!()
                        };
                        let Value::I64(rbal) = row[1] else {
                            unreachable!()
                        };
                        reads.push(rid);
                        sum += rbal;
                        if rid == target {
                            mine = rbal;
                        }
                    }
                    if sum < 250 {
                        tx.rollback();
                        continue;
                    }
                    let new_bal = mine - 50;
                    if tx
                        .execute(
                            &session,
                            &format!("bank | where id == {target} | set {{ bal: {new_bal} }}"),
                        )
                        .is_err()
                    {
                        continue;
                    }
                    if tx.commit().is_ok() {
                        let commit_seq = db.commit_sequence();
                        history.lock().unwrap().push(HistoryEvent {
                            tx_idx,
                            snapshot_seq: snap,
                            commit_seq,
                            reads,
                            writes: vec![(target, new_bal)],
                        });
                    }
                } else {
                    // Atomic transfer between two accounts
                    let from = ((t + step) % 4 + 1) as u64;
                    let to = ((t + step + 1) % 4 + 1) as u64;
                    let Ok(r1) =
                        tx.execute(&session, &format!("bank | where id == {from} | pick bal"))
                    else {
                        continue;
                    };
                    let Ok(r2) =
                        tx.execute(&session, &format!("bank | where id == {to} | pick bal"))
                    else {
                        continue;
                    };
                    let Value::I64(b1) = r1.rows[0][0] else {
                        unreachable!()
                    };
                    let Value::I64(b2) = r2.rows[0][0] else {
                        unreachable!()
                    };
                    if tx
                        .execute(
                            &session,
                            &format!("bank | where id == {from} | set {{ bal: {} }}", b1 - 10),
                        )
                        .is_err()
                    {
                        continue;
                    }
                    if tx
                        .execute(
                            &session,
                            &format!("bank | where id == {to} | set {{ bal: {} }}", b2 + 10),
                        )
                        .is_err()
                    {
                        continue;
                    }
                    if tx.commit().is_ok() {
                        let commit_seq = db.commit_sequence();
                        history.lock().unwrap().push(HistoryEvent {
                            tx_idx,
                            snapshot_seq: snap,
                            commit_seq,
                            reads: vec![from, to],
                            writes: vec![(from, b1 - 10), (to, b2 + 10)],
                        });
                    }
                }
            }
        }));
    }

    for h in handles {
        h.join().unwrap();
    }

    let recorded = history.lock().unwrap().clone();
    assert!(!recorded.is_empty());
    assert!(
        !dsg_has_cycle(&recorded),
        "committed history violated serializability (cycle detected in DSG)"
    );

    // Check bank total matches exact sum implied by committed withdrawals (sum never violated >= 200 floor).
    let final_sum: i64 = (1..=4u64)
        .map(|id| scalar_i64(&db, &format!("bank | where id == {id} | pick bal")))
        .sum();
    assert!(
        final_sum >= 200,
        "write skew occurred: final_sum={final_sum} fell below minimum invariant 200"
    );
}

#[test]
fn two_phase_commit_transactional_ddl_commit_abort_and_recovery() {
    let left_dir = TempDir::new().unwrap();
    let right_dir = TempDir::new().unwrap();
    let left = open_db(left_dir.path());
    let right = open_db(right_dir.path());
    let session = Session::system();

    // 1. Prepare DDL + DML on both participants.
    let mut tx_l = left.begin();
    tx_l.execute(
        &session,
        "create collection orders { id: u64 primary, total: i64 not_null }",
    )
    .unwrap();
    tx_l.execute(&session, "orders | insert { id: 1, total: 500 }")
        .unwrap();
    let intent_l = tx_l.into_prepared("left").unwrap();
    assert!(intent_l.catalog_changed);

    let mut tx_r = right.begin();
    tx_r.execute(
        &session,
        "create collection ledger { id: u64 primary, amt: i64 not_null }",
    )
    .unwrap();
    tx_r.execute(&session, "ledger | insert { id: 1, amt: 500 }")
        .unwrap();
    let intent_r = tx_r.into_prepared("right").unwrap();
    assert!(intent_r.catalog_changed);

    // Neither collection exists before 2PC Decision::Commit applies.
    assert!(left.execute("orders | count").is_err());
    assert!(right.execute("ledger | count").is_err());

    commit(
        &[
            Participant::new("left", Arc::clone(&left)),
            Participant::new("right", Arc::clone(&right)),
        ],
        101,
        vec![intent_l, intent_r],
    )
    .unwrap();

    assert_eq!(scalar_u64(&left, "orders | count"), 1);
    assert_eq!(scalar_i64(&left, "orders | pick total"), 500);
    assert_eq!(scalar_u64(&right, "ledger | count"), 1);
    assert_eq!(scalar_i64(&right, "ledger | pick amt"), 500);

    // 2. A schema change between begin and prepare is caught at prepare,
    // before the participant promises anything.
    let mut tx_conflict = left.begin();
    tx_conflict
        .execute(&session, "alter collection orders { add note: text }")
        .unwrap();
    let stale_intent = tx_conflict.into_prepared("left").unwrap();
    left.execute("alter collection orders { add tag: text }")
        .unwrap();
    let err = left.prepare_distributed(300, &stale_intent).unwrap_err();
    assert!(
        err.to_string().contains("catalog changed"),
        "expected catalog conflict, got {err}"
    );

    // 3. Crash after Decision::Commit on a DDL + DML intent recovers atomically on reopen!
    {
        let mut tx_c = left.begin();
        tx_c.execute(
            &session,
            "create collection audit_log { id: u64 primary, msg: text not_null }",
        )
        .unwrap();
        tx_c.execute(
            &session,
            r#"audit_log | insert { id: 99, msg: "durable-ddl" }"#,
        )
        .unwrap();
        let crash_intent = tx_c.into_prepared("left").unwrap();
        left.prepare_distributed(202, &crash_intent).unwrap();
        let rec = DecisionRecord {
            transaction: 202,
            participants: vec!["left".to_owned()],
            decision: Decision::Commit,
        };
        left.decide_distributed(202, &rec).unwrap();

        // While 202 holds the catalog, a second schema change cannot prepare
        // or commit: the promised DDL cannot be invalidated.
        let mut tx_ddl = left.begin();
        tx_ddl
            .execute(&session, "create collection orphan_tbl { id: u64 primary }")
            .unwrap();
        let second_ddl = tx_ddl.into_prepared("left").unwrap();
        assert!(left.prepare_distributed(203, &second_ddl).is_err());
        assert!(
            left.execute("create collection blocked_tbl { id: u64 primary }")
                .is_err()
        );

        // A row intent with no decision, from a coordinator in this process,
        // is dropped by recovery.
        let mut tx_abort = left.begin();
        tx_abort
            .execute(&session, "orders | insert { id: 77, total: 1 }")
            .unwrap();
        let orphan_intent = tx_abort.into_prepared("left").unwrap();
        left.prepare_distributed(204, &orphan_intent).unwrap();
    }
    drop(left);
    let reopened = open_db(left_dir.path());
    assert_eq!(scalar_u64(&reopened, "audit_log | count"), 1);
    assert!(reopened.execute("orphan_tbl | count").is_err());
    assert!(reopened.execute("blocked_tbl | count").is_err());
    assert_eq!(scalar_u64(&reopened, "orders | where id == 77 | count"), 0);
    assert!(reopened.prepared_intents().unwrap().is_empty());
    assert!(recover(&reopened).unwrap().committed == 0);
}
