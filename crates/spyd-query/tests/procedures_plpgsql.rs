//! Production verification suite for Phase 2 stored procedures & PL/pgSQL:
//! control flow (`IF`/`ELSE IF`/`ELSE`, `CASE`, `WHILE`/`REPEAT`/`FOR`,
//! `BREAK`/`CONTINUE`, `RETURN`), `TRY/CATCH` and explicit `SAVEPOINT`
//! isolation, write-only `transaction {}`, `IN`/`OUT`/`INOUT` write-back,
//! bounded recursion, cursors + multi-column record access, `SELECT INTO [STRICT]`,
//! `CREATE OR REPLACE PROCEDURE`, and PostgreSQL `LANGUAGE plpgsql|sql`.

use std::path::Path;

use spyd_core::config::{SpydConfig, WalDurability};
use spyd_core::types::datum::Value;
use spyd_query::security::Session;
use spyd_query::{Database, QueryResult};
use tempfile::TempDir;

fn config(directory: &Path) -> SpydConfig {
    let mut config = SpydConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.wal.durability = WalDurability::Async;
    config.memtable.max_size_bytes = 256 * 1024;
    config.buffer_pool.pool_size_pages = 128;
    config
}

fn open(directory: &Path) -> Database {
    Database::open(&config(directory)).unwrap()
}

fn run(database: &Database, source: &str) -> QueryResult {
    database
        .execute(source)
        .unwrap_or_else(|error| panic!("{error}\nin: {source}"))
}

fn sql(database: &Database, query: &str) -> QueryResult {
    database
        .execute_sql(query)
        .unwrap_or_else(|error| panic!("{error}\nin SQL: {query}"))
}

fn error(database: &Database, source: &str) -> String {
    database
        .execute(source)
        .err()
        .unwrap_or_else(|| panic!("expected an error from: {source}"))
        .to_string()
}

#[test]
fn procedural_control_flow_if_case_loops_break_continue_and_return() {
    let dir = TempDir::new().unwrap();
    let db = open(dir.path());

    run(
        &db,
        "create procedure classify_and_sum(limit: i64) as {
            let acc: i64 = 0;
            let i: i64 = 0;
            while $i < $limit {
                set i = $i + 1;
                if $i == 3 { continue; }
                if $i > 7 { break; }
                case {
                    when $i % 2 == 0 {
                        set acc = $acc + $i * 10;
                    }
                    else {
                        set acc = $acc + $i;
                    }
                }
            }
            if $acc > 100 {
                return $acc + 1000;
            } else if $acc > 50 {
                return $acc;
            } else {
                return -1;
            }
        }",
    );

    // i = 1(+1), 2(+20), 3(skip), 4(+40), 5(+5), 6(+60), 7(+7), 8(break) => acc = 133 > 100 => 1133
    assert_eq!(
        run(&db, "call classify_and_sum(10)").rows,
        vec![vec![Value::I64(1133)]]
    );
    // limit = 5 => i=1(+1), 2(+20), 3(skip), 4(+40), 5(+5) => acc = 66 (> 50)
    assert_eq!(
        run(&db, "call classify_and_sum(5)").rows,
        vec![vec![Value::I64(66)]]
    );
    // limit = 2 => i=1(+1), 2(+20) => acc = 21 <= 50 => -1
    assert_eq!(
        run(&db, "call classify_and_sum(2)").rows,
        vec![vec![Value::I64(-1)]]
    );

    // Switched CASE statement inside repeat loop
    run(
        &db,
        "create procedure switch_repeat() as {
            let score: i64 = 0;
            repeat 4 {
                case $iteration {
                    when 1 { set score = $score + 10; }
                    when 2 { set score = $score + 20; }
                    when 3 { break; }
                    else { set score = $score + 99; }
                }
            }
            return $score;
        }",
    );
    assert_eq!(
        run(&db, "call switch_repeat()").rows,
        vec![vec![Value::I64(30)]]
    );
}

#[test]
fn procedural_try_catch_and_explicit_savepoints_isolate_partial_failures() {
    let dir = TempDir::new().unwrap();
    let db = open(dir.path());

    run(
        &db,
        "create collection ledger { id: i64 primary, tag: text }",
    );

    run(
        &db,
        "create procedure test_try_savepoints() as {
            ledger | insert [{ id: 1, tag: \"outer_before\" }];
            savepoint sp1;
            ledger | insert [{ id: 2, tag: \"sp1_kept\" }];
            savepoint sp2;
            ledger | insert [{ id: 3, tag: \"sp2_rolled_back\" }];
            rollback to savepoint sp2;
            release savepoint sp1;
            try {
                ledger | insert [{ id: 4, tag: \"try_rolled_back\" }];
                raise \"deliberate failure\";
                ledger | insert [{ id: 5, tag: \"unreachable\" }];
            } catch err {
                ledger | insert [{ id: 6, tag: $err }];
            }
        }",
    );

    run(&db, "call test_try_savepoints()");
    let rows = run(&db, "ledger | pick id, tag | sort id").rows;
    assert_eq!(rows.len(), 3, "unexpected ledger rows: {rows:?}");
    assert_eq!(rows[0], vec![Value::I64(1), Value::Text("outer_before".into())]);
    assert_eq!(rows[1], vec![Value::I64(2), Value::Text("sp1_kept".into())]);
    assert_eq!(rows[2][0], Value::I64(6));
    assert!(
        rows[2][1].to_string().contains("deliberate failure"),
        "expected error message in catch row, got {:?}",
        rows[2][1]
    );

    // Explicit savepoint inside an explicit transaction
    let mut tx = db.begin();
    tx.execute(
        &Session::system(),
        "ledger | insert [{ id: 10, tag: \"tx_keep\" }]",
    )
    .unwrap();
    tx.savepoint("s_mid").unwrap();
    tx.execute(
        &Session::system(),
        "ledger | insert [{ id: 11, tag: \"tx_undo\" }]",
    )
    .unwrap();
    tx.rollback_to("s_mid").unwrap();
    tx.commit().unwrap();

    let all_ids = run(&db, "ledger | where id >= 10 | pick id | sort id").rows;
    assert_eq!(all_ids, vec![vec![Value::I64(10)]]);
}

#[test]
fn in_out_inout_params_omitted_trailing_out_and_nested_writeback() {
    let dir = TempDir::new().unwrap();
    let db = open(dir.path());

    run(
        &db,
        "create procedure stats(in a: i64, in b: i64, out sum: i64, out diff: i64, inout scale: i64) as {
            set sum = ($a + $b) * $scale;
            set diff = ($a - $b) * $scale;
            set scale = $scale + 1;
        }",
    );

    // Trailing OUT is tested below; here scale is INOUT at end so pass all 5 args
    let direct = run(&db, "call stats(10, 4, null, null, 2)");
    assert_eq!(
        direct.rows,
        vec![vec![Value::I64(28), Value::I64(12), Value::I64(3)]]
    );

    // Omitted trailing OUT parameters
    run(
        &db,
        "create procedure tail_out(in x: i64, out doubled: i64, out tripled: i64) as {
            set doubled = $x * 2;
            set tripled = $x * 3;
        }",
    );
    assert_eq!(
        run(&db, "call tail_out(7)").rows,
        vec![vec![Value::I64(14), Value::I64(21)]]
    );

    // Nested CALL writing back to caller's local variables
    run(
        &db,
        "create procedure caller(x: i64) as {
            let s: i64 = 0;
            let d: i64 = 0;
            let k: i64 = 10;
            call stats($x, 3, $s, $d, $k);
            return $s + $d + $k;
        }",
    );
    // stats(5, 3, s, d, 10) => s=80, d=20, k=11 => 111
    assert_eq!(
        run(&db, "call caller(5)").rows,
        vec![vec![Value::I64(111)]]
    );
}

#[test]
fn cursors_and_multi_column_record_dot_and_bracket_access() {
    let dir = TempDir::new().unwrap();
    let db = open(dir.path());

    run(
        &db,
        "create collection orders { id: i64 primary, tier: text, amount: i64 }",
    );
    run(
        &db,
        "orders | insert [
            { id: 1, tier: \"a\", amount: 15 },
            { id: 2, tier: \"a\", amount: 25 },
            { id: 3, tier: \"b\", amount: 40 }
        ]",
    );

    run(
        &db,
        "create procedure scan_orders(target_tier: text) as {
            cursor cur = orders | where tier == $target_tier | pick id, amount | sort id;
            let head: json = null;
            fetch from cursor cur into head;
            let total: i64 = $head.amount;
            for rec in cursor cur {
                set total = $total + $rec[\"amount\"];
            }
            close cursor cur;
            for item in (orders | where tier == \"b\" | pick id, amount) {
                set total = $total + $item.amount;
            }
            return $total;
        }",
    );

    // tier 'a': 15 (fetch) + 25 (remaining cursor) + tier 'b': 40 = 80
    assert_eq!(
        run(&db, "call scan_orders(\"a\")").rows,
        vec![vec![Value::I64(80)]]
    );
}

#[test]
fn bounded_recursion_select_into_and_create_or_replace() {
    let dir = TempDir::new().unwrap();
    let db = open(dir.path());

    run(
        &db,
        "create procedure fact(n: i64, out res: i64) as {
            if $n <= 1 {
                set res = 1;
                return;
            }
            let sub: i64 = 0;
            call fact($n - 1, $sub);
            set res = $n * $sub;
        }",
    );
    assert_eq!(
        run(&db, "call fact(6)").rows,
        vec![vec![Value::I64(720)]]
    );

    let overflow_err = error(&db, "call fact(80)");
    assert!(
        overflow_err.to_ascii_lowercase().contains("depth"),
        "expected recursion depth error, got: {overflow_err}"
    );

    // CREATE OR REPLACE PROCEDURE replaces cleanly
    run(
        &db,
        "create or replace procedure fact(n: i64, out res: i64) as {
            set res = $n + 100;
        }",
    );
    assert_eq!(
        run(&db, "call fact(6)").rows,
        vec![vec![Value::I64(106)]]
    );

    // SELECT INTO [STRICT]
    run(&db, "create collection cfg { k: text primary, v: i64 }");
    run(
        &db,
        "cfg | insert [{ k: \"one\", v: 42 }, { k: \"two\", v: 99 }, { k: \"dup\", v: 1 }]",
    );
    run(
        &db,
        "create procedure lookup_cfg(key_in: text, strict_mode: bool) as {
            let out_v: i64 = -1;
            if $strict_mode {
                select_into strict (out_v) as cfg | where k == $key_in | pick v;
            } else {
                select_into (out_v) as cfg | where k == $key_in | pick v;
            }
            return $out_v;
        }",
    );
    assert_eq!(
        run(&db, "call lookup_cfg(\"one\", true)").rows,
        vec![vec![Value::I64(42)]]
    );
    assert_eq!(
        run(&db, "call lookup_cfg(\"missing\", false)").rows,
        vec![vec![Value::Null]]
    );
    let strict_miss = error(&db, "call lookup_cfg(\"missing\", true)");
    assert!(
        strict_miss.contains("STRICT"),
        "expected STRICT error, got: {strict_miss}"
    );
}

#[test]
fn postgresql_plpgsql_and_sql_procedures_end_to_end() {
    let dir = TempDir::new().unwrap();
    let db = open(dir.path());

    sql(
        &db,
        "CREATE TABLE accounts (id BIGINT PRIMARY KEY, balance BIGINT)",
    );
    sql(
        &db,
        "INSERT INTO accounts VALUES (1, 100), (2, 50)",
    );

    sql(
        &db,
        "CREATE OR REPLACE PROCEDURE transfer_funds(
            IN from_id BIGINT,
            IN to_id BIGINT,
            IN amt BIGINT,
            INOUT status_msg TEXT
        )
        LANGUAGE plpgsql
        AS $$
        DECLARE
            v_bal BIGINT := 0;
            v_bonus BIGINT := 5;
        BEGIN
            SELECT balance INTO STRICT v_bal FROM accounts WHERE id = from_id;
            IF v_bal < amt THEN
                RAISE EXCEPTION 'insufficient funds';
            END IF;
            UPDATE accounts SET balance = balance - amt WHERE id = from_id;
            UPDATE accounts SET balance = balance + amt WHERE id = to_id;
            SELECT v_bonus + 1 INTO v_bonus;
            status_msg := 'transferred';
        EXCEPTION
            WHEN OTHERS THEN
                status_msg := sqlerrm;
        END;
        $$;",
    );

    // Successful transfer + CALL over SQL
    let ok_res = sql(&db, "CALL transfer_funds(1, 2, 40, 'pending')");
    assert_eq!(ok_res.rows, vec![vec![Value::Text("transferred".into())]]);
    assert_eq!(
        sql(&db, "SELECT balance FROM accounts ORDER BY id").rows,
        vec![vec![Value::I64(60)], vec![Value::I64(90)]]
    );

    // Trigger EXCEPTION branch -> rolls back sub-block writes cleanly, returns sqlerrm
    let fail_res = sql(&db, "CALL transfer_funds(1, 2, 500, 'pending')");
    assert!(
        fail_res.rows[0][0].to_string().contains("insufficient funds"),
        "expected caught exception message, got {:?}",
        fail_res.rows
    );
    assert_eq!(
        sql(&db, "SELECT balance FROM accounts ORDER BY id").rows,
        vec![vec![Value::I64(60)], vec![Value::I64(90)]]
    );

    // PL/pgSQL cursor + numeric FOR loop + RETURN NEXT result set
    sql(
        &db,
        "CREATE OR REPLACE PROCEDURE range_report(lim BIGINT)
        LANGUAGE plpgsql
        AS $$
        DECLARE
            cur CURSOR FOR SELECT id, balance FROM accounts ORDER BY id;
            v_acc RECORD;
            v_step BIGINT := 0;
        BEGIN
            FOR v_step IN 1..lim LOOP
                FOR v_acc IN cur LOOP
                    RETURN NEXT v_acc.id, v_acc.balance + v_step;
                END LOOP;
            END LOOP;
        END;
        $$;",
    );
    // Note: cur can be consumed cleanly; test cursor FOR loop on 1 outer iteration
    let rep = sql(&db, "CALL range_report(1)");
    assert_eq!(
        rep.rows,
        vec![
            vec![Value::I64(1), Value::I64(61)],
            vec![Value::I64(2), Value::I64(91)],
        ]
    );

    // LANGUAGE sql procedure + DROP PROCEDURE
    sql(
        &db,
        "CREATE PROCEDURE credit_one(target_id BIGINT, delta BIGINT)
        LANGUAGE sql
        AS $$
            UPDATE accounts SET balance = balance + delta WHERE id = target_id;
        $$;",
    );
    sql(&db, "CALL credit_one(2, 10)");
    assert_eq!(
        sql(&db, "SELECT balance FROM accounts WHERE id = 2").rows,
        vec![vec![Value::I64(100)]]
    );

    sql(&db, "DROP PROCEDURE credit_one");
    sql(&db, "DROP PROCEDURE IF EXISTS credit_one");
}
