//! Production verification suite for Phase 3:
//! - Parameterized scalar UDFs (`SpydQL` & SQL `LANGUAGE sql`), `OR REPLACE`, persistence
//! - Multi-statement procedural scalar UDFs (`SpydQL` & `LANGUAGE plpgsql`), write rejection
//! - Table-Valued Functions (`-> table(...)` / `RETURNS TABLE(...)`), query + procedural
//!   `RETURN NEXT` / `RETURN QUERY`, SpydQL `JOIN`, SQL `FROM tvf(...)` + `JOIN`
//! - Custom User-Defined Aggregates (`CREATE AGGREGATE` in SpydQL `| agg` & SQL `GROUP BY`)
//! - Polymorphic function overloading, minimal widening, ambiguity rejection, signature `DROP`
//! - Sandboxed pure-Rust WebAssembly 1.0 MVP UDFs (`LANGUAGE wasm`)

use std::path::Path;

use spyd_core::config::{SpydConfig, WalDurability};
use spyd_core::types::datum::Value;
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

fn sql_error(database: &Database, query: &str) -> String {
    database
        .execute_sql(query)
        .err()
        .unwrap_or_else(|| panic!("expected an SQL error from: {query}"))
        .to_string()
}

// ---------------------------------------------------------------------------
// Minimal WASM 1.0 MVP binary builder for deterministic bytecode tests
// ---------------------------------------------------------------------------

fn encode_u32_leb(mut val: u32, out: &mut Vec<u8>) {
    loop {
        let mut byte = (val & 0x7f) as u8;
        val >>= 7;
        if val != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if val == 0 {
            break;
        }
    }
}

fn encode_i32_leb(mut val: i32, out: &mut Vec<u8>) {
    loop {
        let byte = (val & 0x7f) as u8;
        val >>= 7;
        let done = (val == 0 && (byte & 0x40) == 0) || (val == -1 && (byte & 0x40) != 0);
        out.push(if done { byte } else { byte | 0x80 });
        if done {
            break;
        }
    }
}

fn push_section(out: &mut Vec<u8>, id: u8, payload: &[u8]) {
    out.push(id);
    encode_u32_leb(payload.len() as u32, out);
    out.extend_from_slice(payload);
}

#[derive(Clone, Copy)]
enum WVal {
    I32 = 0x7f,
    I64 = 0x7e,
    F64 = 0x7c,
}

type WasmFuncSig<'a> = (&'a [WVal], &'a [WVal]);
type WasmCodeBody<'a> = (&'a [(u32, WVal)], &'a [u8]);

fn build_wasm(
    types: &[WasmFuncSig<'_>],
    imports: Option<(&str, &str, u32)>,
    func_type_indices: &[u32],
    memory_pages: Option<u32>,
    exports: &[(&str, u32)],
    bodies: &[WasmCodeBody<'_>],
    data_segments: &[(i32, &[u8])],
) -> Vec<u8> {
    let mut wasm = vec![0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00];

    // Section 1: Type
    let mut sec1 = Vec::new();
    encode_u32_leb(types.len() as u32, &mut sec1);
    for (params, results) in types {
        sec1.push(0x60);
        encode_u32_leb(params.len() as u32, &mut sec1);
        for p in *params {
            sec1.push(*p as u8);
        }
        encode_u32_leb(results.len() as u32, &mut sec1);
        for r in *results {
            sec1.push(*r as u8);
        }
    }
    push_section(&mut wasm, 1, &sec1);

    // Optional Section 2: Import (function import)
    if let Some((module, name, type_idx)) = imports {
        let mut sec2 = Vec::new();
        encode_u32_leb(1, &mut sec2);
        encode_u32_leb(module.len() as u32, &mut sec2);
        sec2.extend_from_slice(module.as_bytes());
        encode_u32_leb(name.len() as u32, &mut sec2);
        sec2.extend_from_slice(name.as_bytes());
        sec2.push(0x00); // func import
        encode_u32_leb(type_idx, &mut sec2);
        push_section(&mut wasm, 2, &sec2);
    }

    // Section 3: Function
    let mut sec3 = Vec::new();
    encode_u32_leb(func_type_indices.len() as u32, &mut sec3);
    for &idx in func_type_indices {
        encode_u32_leb(idx, &mut sec3);
    }
    push_section(&mut wasm, 3, &sec3);

    // Optional Section 5: Memory
    if let Some(pages) = memory_pages {
        let mut sec5 = Vec::new();
        encode_u32_leb(1, &mut sec5);
        sec5.push(0x00); // min only
        encode_u32_leb(pages, &mut sec5);
        push_section(&mut wasm, 5, &sec5);
    }

    // Section 7: Export
    if !exports.is_empty() {
        let mut sec7 = Vec::new();
        encode_u32_leb(exports.len() as u32, &mut sec7);
        for (name, func_idx) in exports {
            encode_u32_leb(name.len() as u32, &mut sec7);
            sec7.extend_from_slice(name.as_bytes());
            sec7.push(0x00); // func export
            encode_u32_leb(*func_idx, &mut sec7);
        }
        push_section(&mut wasm, 7, &sec7);
    }

    // Section 10: Code
    let mut sec10 = Vec::new();
    encode_u32_leb(bodies.len() as u32, &mut sec10);
    for (locals, code) in bodies {
        let mut body = Vec::new();
        encode_u32_leb(locals.len() as u32, &mut body);
        for (count, ty) in *locals {
            encode_u32_leb(*count, &mut body);
            body.push(*ty as u8);
        }
        body.extend_from_slice(code);
        body.push(0x0b); // end
        encode_u32_leb(body.len() as u32, &mut sec10);
        sec10.extend_from_slice(&body);
    }
    push_section(&mut wasm, 10, &sec10);

    // Optional Section 11: Data
    if !data_segments.is_empty() {
        let mut sec11 = Vec::new();
        encode_u32_leb(data_segments.len() as u32, &mut sec11);
        for (offset, bytes) in data_segments {
            sec11.push(0x00); // memory 0 active
            sec11.push(0x41); // i32.const
            encode_i32_leb(*offset, &mut sec11);
            sec11.push(0x0b); // end offset expr
            encode_u32_leb(bytes.len() as u32, &mut sec11);
            sec11.extend_from_slice(bytes);
        }
        push_section(&mut wasm, 11, &sec11);
    }

    wasm
}

fn to_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::from("0x");
    for &b in bytes {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0xf) as usize] as char);
    }
    s
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[test]
fn parameterized_and_procedural_scalar_udfs_persist_and_reject_writes() {
    let dir = TempDir::new().unwrap();
    {
        let db = open(dir.path());
        run(
            &db,
            "create collection orders { id: i64 primary, customer: text, amount: f64 }",
        );
        run(
            &db,
            r#"orders | insert [ { id: 1, customer: "alice", amount: 100.0 }, { id: 2, customer: "bob", amount: 250.0 } ]"#,
        );

        // Parameterized SpydQL scalar UDF + OR REPLACE.
        run(
            &db,
            "create function scale_price(price: f64, tax: f64) -> f64 as $price * (1.0 + $tax)",
        );
        let r = run(
            &db,
            "orders | sort id | pick id, scale_price(amount, 0.25) as gross",
        );
        assert_eq!(
            r.rows,
            vec![
                vec![Value::I64(1), Value::F64(125.0)],
                vec![Value::I64(2), Value::F64(312.5)],
            ]
        );

        run(
            &db,
            "create or replace function scale_price(price: f64, tax: f64) -> f64 as $price * (1.0 + $tax * 2.0)",
        );
        let r2 = run(
            &db,
            "orders | sort id | pick id, scale_price(amount, 0.25) as gross",
        );
        assert_eq!(
            r2.rows,
            vec![
                vec![Value::I64(1), Value::F64(150.0)],
                vec![Value::I64(2), Value::F64(375.0)],
            ]
        );

        // PostgreSQL SQL LANGUAGE sql scalar UDF + FROM-less constant select.
        sql(
            &db,
            "CREATE OR REPLACE FUNCTION calc_discount(price double precision, pct double precision) RETURNS double precision LANGUAGE sql AS $$ SELECT price * (1.0 - pct) $$",
        );
        let c = sql(&db, "SELECT calc_discount(100.0, 0.25) AS net");
        assert_eq!(c.rows, vec![vec![Value::F64(75.0)]]);
        let s = sql(
            &db,
            "SELECT id, calc_discount(amount, 0.2) AS net FROM orders ORDER BY id",
        );
        assert_eq!(
            s.rows,
            vec![
                vec![Value::I64(1), Value::F64(80.0)],
                vec![Value::I64(2), Value::F64(200.0)],
            ]
        );

        // Multi-statement procedural scalar UDF (SpydQL & PL/pgSQL).
        run(
            &db,
            "create function sum_to_n(n: i64) -> i64 as {
                let total: i64 = 0;
                let i: i64 = 1;
                while $i <= $n {
                    set total = $total + $i;
                    set i = $i + 1;
                }
                return $total;
            }",
        );
        let sum_res = sql(&db, "SELECT sum_to_n(5) AS s");
        assert_eq!(sum_res.rows, vec![vec![Value::I64(15)]]);

        sql(
            &db,
            "CREATE FUNCTION tier_of(score double precision) RETURNS text LANGUAGE plpgsql AS $$
            DECLARE label text := 'standard';
            BEGIN
                IF score >= 200 THEN
                    label := 'platinum';
                ELSIF score >= 100 THEN
                    label := 'gold';
                END IF;
                RETURN label;
            END;
            $$",
        );
        let tiers = sql(
            &db,
            "SELECT id, tier_of(amount) AS tier FROM orders ORDER BY id",
        );
        assert_eq!(
            tiers.rows,
            vec![
                vec![Value::I64(1), Value::Text("gold".into())],
                vec![Value::I64(2), Value::Text("platinum".into())],
            ]
        );

        // Scalar UDFs must reject table mutations and transactions at DDL time.
        let write_err = error(
            &db,
            r#"create function bad_mut(k: i64) -> i64 as { orders | insert { id: $k, customer: "x", amount: 1.0 }; return 1; }"#,
        );
        assert!(
            write_err.contains("read-only") || write_err.contains("not allowed"),
            "unexpected scalar write rejection message: {write_err}"
        );
    }

    // Verify full catalog persistence across reopen.
    let reopened = open(dir.path());
    assert_eq!(
        sql(&reopened, "SELECT sum_to_n(4)").rows,
        vec![vec![Value::I64(10)]]
    );
    assert_eq!(
        sql(&reopened, "SELECT calc_discount(200.0, 0.1)").rows,
        vec![vec![Value::F64(180.0)]]
    );
}

#[test]
fn table_valued_functions_query_and_procedural_with_joins() {
    let dir = TempDir::new().unwrap();
    let db = open(dir.path());
    run(
        &db,
        "create collection orders { id: i64 primary, customer: text, amount: f64 }",
    );
    run(
        &db,
        r#"orders | insert [ { id: 1, customer: "alice", amount: 40.0 }, { id: 2, customer: "bob", amount: 120.0 }, { id: 3, customer: "carol", amount: 220.0 } ]"#,
    );

    // 1) Query-backed TVF in SpydQL.
    run(
        &db,
        "create function high_orders(min_amt: f64) -> table(id: i64, customer: text, amount: f64) as orders | where amount >= $min_amt | sort id | pick id, customer, amount",
    );
    let q = run(&db, "high_orders(100.0) | pick id, customer");
    assert_eq!(
        q.rows,
        vec![
            vec![Value::I64(2), Value::Text("bob".into())],
            vec![Value::I64(3), Value::Text("carol".into())],
        ]
    );
    let sq = sql(
        &db,
        "SELECT id, amount FROM high_orders(100.0) ORDER BY id DESC",
    );
    assert_eq!(
        sq.rows,
        vec![
            vec![Value::I64(3), Value::F64(220.0)],
            vec![Value::I64(2), Value::F64(120.0)],
        ]
    );

    // Scalar call of a TVF is refused cleanly.
    let bad_scalar = error(&db, "orders | pick high_orders(10.0)");
    assert!(bad_scalar.contains("table-valued"), "{bad_scalar}");

    // 2) Procedural PL/pgSQL TVF with RETURN NEXT.
    sql(
        &db,
        "CREATE FUNCTION gen_sq(n bigint) RETURNS TABLE(k bigint, sq bigint) LANGUAGE plpgsql AS $$
        DECLARE i bigint := 1;
        BEGIN
            WHILE i <= n LOOP
                RETURN NEXT i, i * i;
                i := i + 1;
            END LOOP;
        END;
        $$",
    );
    let gen_rows = sql(&db, "SELECT k, sq FROM gen_sq(3) ORDER BY k");
    assert_eq!(
        gen_rows.rows,
        vec![
            vec![Value::I64(1), Value::I64(1)],
            vec![Value::I64(2), Value::I64(4)],
            vec![Value::I64(3), Value::I64(9)],
        ]
    );

    // 3) Procedural SpydQL TVF with RETURN QUERY + JOIN against a collection.
    run(
        &db,
        "create function match_orders(min_amt: f64) -> table(oid: i64, cust: text) as { return query orders | where amount >= $min_amt | sort id | pick id, customer; }",
    );
    let joined_spyd = run(
        &db,
        "orders | join gen_sq(3) as g on id == g.k | sort id | pick id, customer, g.sq",
    );
    assert_eq!(
        joined_spyd.rows,
        vec![
            vec![Value::I64(1), Value::Text("alice".into()), Value::I64(1)],
            vec![Value::I64(2), Value::Text("bob".into()), Value::I64(4)],
            vec![Value::I64(3), Value::Text("carol".into()), Value::I64(9)],
        ]
    );

    let joined_sql = sql(
        &db,
        "SELECT o.id, o.customer, m.cust FROM orders o JOIN match_orders(100.0) AS m ON o.id = m.oid ORDER BY o.id",
    );
    assert_eq!(
        joined_sql.rows,
        vec![
            vec![
                Value::I64(2),
                Value::Text("bob".into()),
                Value::Text("bob".into())
            ],
            vec![
                Value::I64(3),
                Value::Text("carol".into()),
                Value::Text("carol".into())
            ],
        ]
    );
}

#[test]
fn custom_user_defined_aggregates_in_spydql_and_sql() {
    let dir = TempDir::new().unwrap();
    let db = open(dir.path());
    run(
        &db,
        "create collection nums { id: i64 primary, grp: text, val: i64 }",
    );
    run(
        &db,
        r#"nums | insert [ { id: 1, grp: "a", val: 2 }, { id: 2, grp: "a", val: 3 }, { id: 3, grp: "a", val: null }, { id: 4, grp: "b", val: 5 }, { id: 5, grp: "b", val: 4 } ]"#,
    );

    // UDA with combine + final using JSON accumulator state.
    run(
        &db,
        r#"create aggregate sum_sq_avg(i64) state json -> f64 init { s: 0.0, c: 0 } step { s: cast($state["s"] as f64) + cast($value * $value as f64), c: cast($state["c"] as i64) + 1 } combine { s: cast($left["s"] as f64) + cast($right["s"] as f64), c: cast($left["c"] as i64) + cast($right["c"] as i64) } final case when cast($state["c"] as i64) == 0 then cast(0.0 as f64) else cast($state["s"] as f64) / cast($state["c"] as f64) end"#,
    );

    // Group 'a': (2^2 + 3^2) / 2 = 13 / 2 = 6.5 (NULL skipped).
    // Group 'b': (5^2 + 4^2) / 2 = 41 / 2 = 20.5.
    let res = run(
        &db,
        "nums | group by grp | agg sum_sq_avg(val) as msq | sort grp",
    );
    assert_eq!(
        res.rows,
        vec![
            vec![Value::Text("a".into()), Value::F64(6.5)],
            vec![Value::Text("b".into()), Value::F64(20.5)],
        ]
    );

    // SQL GROUP BY with custom aggregate.
    let sql_res = sql(
        &db,
        "SELECT grp, sum_sq_avg(val) AS msq FROM nums GROUP BY grp ORDER BY grp",
    );
    assert_eq!(sql_res.rows, res.rows);

    // PostgreSQL CREATE AGGREGATE syntax WITHOUT combine (buffered exact step folding).
    run(
        &db,
        "create function prod_step(acc: i64, x: i64) -> i64 as $acc * $x",
    );
    sql(
        &db,
        "CREATE AGGREGATE product_agg(bigint) (SFUNC = prod_step, STYPE = bigint, INITCOND = '1')",
    );
    let prod = sql(
        &db,
        "SELECT grp, product_agg(val) AS p FROM nums GROUP BY grp ORDER BY grp",
    );
    assert_eq!(
        prod.rows,
        vec![
            vec![Value::Text("a".into()), Value::I64(6)],
            vec![Value::Text("b".into()), Value::I64(20)],
        ]
    );

    // Empty global group runs init + finalize.
    let empty_global = sql(
        &db,
        "SELECT sum_sq_avg(val) AS msq FROM nums WHERE id > 999",
    );
    assert_eq!(empty_global.rows, vec![vec![Value::F64(0.0)]]);

    // Calling a custom aggregate outside `agg` / GROUP BY gives clear guidance.
    let misuse = error(&db, "nums | pick product_agg(val)");
    assert!(misuse.contains("agg"), "{misuse}");

    sql(&db, "DROP AGGREGATE product_agg");
    sql(&db, "DROP AGGREGATE IF EXISTS product_agg");
    assert!(sql_error(&db, "DROP AGGREGATE product_agg").contains("no aggregate"));
}

#[test]
fn polymorphic_function_overloading_widening_ambiguity_and_drop() {
    let dir = TempDir::new().unwrap();
    let db = open(dir.path());
    run(
        &db,
        "create collection t { id: i64 primary, small: i8, big: i64, flt: f64, s: text }",
    );
    run(
        &db,
        r#"t | insert { id: 1, small: 7, big: 42, flt: 3.5, s: "hi" }"#,
    );

    // Multiple overloads sharing one name across types and arities.
    run(&db, r#"create function fmt(x: i64) -> text as "i64""#);
    run(&db, r#"create function fmt(x: f64) -> text as "f64""#);
    run(&db, r#"create function fmt(x: text) -> text as "text""#);
    run(
        &db,
        r#"create function fmt(a: i64, b: i64) -> text as "pair_i64""#,
    );

    let res = run(
        &db,
        "t | pick fmt(big) as a, fmt(flt) as b, fmt(s) as c, fmt(big, 1) as d",
    );
    assert_eq!(
        res.rows,
        vec![vec![
            Value::Text("i64".into()),
            Value::Text("f64".into()),
            Value::Text("text".into()),
            Value::Text("pair_i64".into()),
        ]]
    );

    // Closest widening wins: i8 picks i32 over i64.
    run(
        &db,
        r#"create function pick_width(x: i32) -> text as "w32""#,
    );
    run(
        &db,
        r#"create function pick_width(x: i64) -> text as "w64""#,
    );
    let w = run(
        &db,
        "t | pick pick_width(small) as small_w, pick_width(big) as big_w",
    );
    assert_eq!(
        w.rows,
        vec![vec![Value::Text("w32".into()), Value::Text("w64".into())]]
    );

    // Tied widening reports ambiguous overload error cleanly.
    run(
        &db,
        r#"create function ambig(a: i64, b: f64) -> text as "first""#,
    );
    run(
        &db,
        r#"create function ambig(a: f64, b: i64) -> text as "second""#,
    );
    let ambig_err = error(&db, "t | pick ambig(1, 2)");
    assert!(ambig_err.contains("ambiguous"), "{ambig_err}");

    // Bare DROP FUNCTION is rejected when multiple overloads exist.
    let drop_ambig = error(&db, "drop function fmt");
    assert!(drop_ambig.contains("not unique"), "{drop_ambig}");

    // Signature-specific DROP removes only the targeted overload.
    sql(&db, "DROP FUNCTION fmt(double precision)");
    assert!(error(&db, "t | pick fmt(flt)").contains("no overload"));
    assert_eq!(
        run(&db, "t | pick fmt(big) as a, fmt(s) as b").rows,
        vec![vec![Value::Text("i64".into()), Value::Text("text".into())]]
    );

    sql(&db, "DROP FUNCTION fmt(bigint)");
    sql(&db, "DROP FUNCTION fmt(bigint, bigint)");
    // When only one overload (`fmt(text)`) remains, bare drop succeeds unambiguously.
    run(&db, "drop function fmt");
    assert!(error(&db, r#"t | pick fmt("abc")"#).contains("no function"));
}

#[test]
fn wasm_udfs_execute_math_loops_memory_and_enforce_sandbox_bounds() {
    let dir = TempDir::new().unwrap();
    let db = open(dir.path());
    run(
        &db,
        "create collection nums { id: i64 primary, x: i64, y: f64 }",
    );
    run(
        &db,
        "nums | insert [ { id: 1, x: 5, y: 2.5 }, { id: 2, x: 6, y: 4.0 } ]",
    );

    // 1) Integer (i64, i64) -> i64: 2 * a + b
    let wasm_add_mul = build_wasm(
        &[(&[WVal::I64, WVal::I64], &[WVal::I64])],
        None,
        &[0],
        None,
        &[("calc", 0)],
        &[(
            &[],
            &[
                0x20, 0x00, // local.get 0
                0x42, 0x02, // i64.const 2
                0x7e, // i64.mul
                0x20, 0x01, // local.get 1
                0x7c, // i64.add
            ],
        )],
        &[],
    );
    let hex_add_mul = to_hex(&wasm_add_mul);
    run(
        &db,
        &format!(
            r#"create function w_calc(a: i64, b: i64) -> i64 language wasm entry "calc" as "{hex_add_mul}""#
        ),
    );
    let r1 = run(&db, "nums | sort id | pick id, w_calc(x, 3) as res");
    assert_eq!(
        r1.rows,
        vec![
            vec![Value::I64(1), Value::I64(13)],
            vec![Value::I64(2), Value::I64(15)],
        ]
    );

    // 2) Floating point f64 * f64 via SQL DDL: y * (y + 1.0)
    let wasm_float = build_wasm(
        &[(&[WVal::F64], &[WVal::F64])],
        None,
        &[0],
        None,
        &[("w_quad", 0)],
        &[(
            &[],
            &[
                0x20, 0x00, // local.get 0
                0x20, 0x00, // local.get 0
                0x44, 0, 0, 0, 0, 0, 0, 0xf0, 0x3f, // f64.const 1.0
                0xa0, // f64.add
                0xa2, // f64.mul
            ],
        )],
        &[],
    );
    let b64_float = {
        use base64::Engine as _;
        base64::engine::general_purpose::STANDARD.encode(&wasm_float)
    };
    sql(
        &db,
        &format!(
            "CREATE FUNCTION w_quad(y double precision) RETURNS double precision LANGUAGE wasm AS '{b64_float}'"
        ),
    );
    assert_eq!(
        sql(&db, "SELECT w_quad(3.0)").rows,
        vec![vec![Value::F64(12.0)]]
    );

    // 3) Loop computing sum 1..=n (block/loop/br_if)
    let wasm_sum_loop = build_wasm(
        &[(&[WVal::I64], &[WVal::I64])],
        None,
        &[0],
        None,
        &[("sum_loop", 0)],
        &[(
            &[(2, WVal::I64)], // local 1 = acc, local 2 = i
            &[
                0x42, 0x01, // i64.const 1
                0x21, 0x02, // local.set 2 (i = 1)
                0x02, 0x40, // block
                0x03, 0x40, // loop
                0x20, 0x02, // local.get 2
                0x20, 0x00, // local.get 0
                0x55, // i64.gt_s (i > n)
                0x0d, 0x01, // br_if 1 (break block)
                0x20, 0x01, // local.get 1 (acc)
                0x20, 0x02, // local.get 2 (i)
                0x7c, // i64.add
                0x21, 0x01, // local.set 1
                0x20, 0x02, // local.get 2
                0x42, 0x01, // i64.const 1
                0x7c, // i64.add
                0x21, 0x02, // local.set 2
                0x0c, 0x00, // br 0 (continue loop)
                0x0b, // end loop
                0x0b, // end block
                0x20, 0x01, // local.get 1
            ],
        )],
        &[],
    );
    run(
        &db,
        &format!(
            r#"create function w_sum(n: i64) -> i64 language wasm entry "sum_loop" as "{}""#,
            to_hex(&wasm_sum_loop)
        ),
    );
    assert_eq!(
        sql(&db, "SELECT w_sum(10)").rows,
        vec![vec![Value::I64(55)]]
    );

    // 4) Linear memory store + load + active data segment (data[0] = 100i32, store arg at [16], return data[0] + mem[16])
    let wasm_mem = build_wasm(
        &[(&[WVal::I32], &[WVal::I32])],
        None,
        &[0],
        Some(1),
        &[("mem_add", 0)],
        &[(
            &[],
            &[
                0x41, 0x10, // i32.const 16
                0x20, 0x00, // local.get 0
                0x36, 0x02, 0x00, // i32.store align=2 offset=0
                0x41, 0x00, // i32.const 0
                0x28, 0x02, 0x00, // i32.load align=2 offset=0
                0x41, 0x10, // i32.const 16
                0x28, 0x02, 0x00, // i32.load align=2 offset=0
                0x6a, // i32.add
            ],
        )],
        &[(0, &100i32.to_le_bytes())],
    );
    run(
        &db,
        &format!(
            r#"create function w_mem(v: i32) -> i32 language wasm entry "mem_add" as "{}""#,
            to_hex(&wasm_mem)
        ),
    );
    assert_eq!(
        sql(&db, "SELECT w_mem(CAST(23 AS INTEGER))").rows,
        vec![vec![Value::I32(123)]]
    );

    // 5) Infinite loop traps deterministically on MAX_WASM_FUEL.
    let wasm_inf = build_wasm(
        &[(&[], &[WVal::I64])],
        None,
        &[0],
        None,
        &[("spin", 0)],
        &[(
            &[],
            &[
                0x03, 0x40, // loop
                0x0c, 0x00, // br 0
                0x0b, // end
                0x42, 0x00, // i64.const 0
            ],
        )],
        &[],
    );
    run(
        &db,
        &format!(
            r#"create function w_spin() -> i64 language wasm entry "spin" as "{}""#,
            to_hex(&wasm_inf)
        ),
    );
    let fuel_err = error(&db, "nums | take 1 | pick w_spin()");
    assert!(
        fuel_err.to_ascii_lowercase().contains("fuel"),
        "expected fuel limit trap, got: {fuel_err}"
    );

    // 6) Infinite recursion traps deterministically on MAX_WASM_CALL_DEPTH.
    let wasm_rec = build_wasm(
        &[(&[WVal::I64], &[WVal::I64])],
        None,
        &[0],
        None,
        &[("rec", 0)],
        &[(
            &[],
            &[
                0x20, 0x00, // local.get 0
                0x10, 0x00, // call 0
            ],
        )],
        &[],
    );
    run(
        &db,
        &format!(
            r#"create function w_rec(n: i64) -> i64 language wasm entry "rec" as "{}""#,
            to_hex(&wasm_rec)
        ),
    );
    let depth_err = error(&db, "nums | take 1 | pick w_rec(1)");
    assert!(
        depth_err.to_ascii_lowercase().contains("depth"),
        "expected call depth trap, got: {depth_err}"
    );

    // 7) Module with a host import is rejected at DDL time.
    let wasm_imp = build_wasm(
        &[(&[], &[WVal::I64])],
        Some(("env", "host_fn", 0)),
        &[0],
        None,
        &[("bad", 1)],
        &[(&[], &[0x42, 0x00])],
        &[],
    );
    let imp_err = error(
        &db,
        &format!(
            r#"create function w_imp() -> i64 language wasm entry "bad" as "{}""#,
            to_hex(&wasm_imp)
        ),
    );
    assert!(
        imp_err.to_ascii_lowercase().contains("import"),
        "expected host import rejection, got: {imp_err}"
    );
}
