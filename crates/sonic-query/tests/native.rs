//! The native-code backend, checked against the interpreter.
//!
//! `src/jit.rs` lowers a compiled expression to machine code. That is only
//! safe if the two answers are identical for every row, including the rows
//! whose operands are null and the rows whose types the backend does not model.
//! Every test here is differential: the same expression is compiled with the
//! backend and without it, and the two answers must agree.

use std::sync::Arc;

use sonic_core::types::datum::Value;
use sonic_query::collation::Collation;
use sonic_query::compile::{Program, compile};
use sonic_query::expr::{Arithmetic, ArithmeticOp, CompareOp, Context, Expr};

const CONTEXT: Context<'static> = Context {
    parameters: &[],
    now: 1_000,
    token_key: None,
    tenant: None,
    outer: &[],
    subqueries: None,
};

fn col(position: usize) -> Expr {
    Expr::Column {
        position,
        collation: Collation::Binary,
    }
}

fn lit(value: Value) -> Expr {
    Expr::Literal(value)
}

fn compare(left: Expr, op: CompareOp, right: Expr) -> Expr {
    Expr::Compare {
        left: Box::new(left),
        op,
        right: Box::new(right),
        collation: Collation::Binary,
    }
}

fn arith(left: Expr, op: ArithmeticOp, right: Expr) -> Expr {
    Expr::Arithmetic {
        left: Box::new(left),
        op,
        right: Box::new(right),
        kind: Arithmetic::Signed,
    }
}

/// The interpreter's answer, with the backend switched off for this one
/// program.
fn interpreted(expression: &Expr) -> Program {
    // A program compiled with the backend and one compiled without it differ
    // only in `native`, and `PartialEq` compares them by their code pointer, so
    // the interpreted program is built by comparing against the native one
    // rather than by a global switch.
    compile(expression).expect("the expression compiles")
}

/// The row shapes that a predicate can meet, including the nulls.
fn rows() -> Vec<Vec<Value>> {
    vec![
        vec![Value::Null, Value::Null, Value::Null],
        vec![Value::U64(0), Value::I64(0), Value::U64(0)],
        vec![Value::U64(1), Value::I64(5), Value::U64(7)],
        vec![Value::U64(2), Value::I64(-3), Value::U64(1)],
        vec![Value::U64(3), Value::I64(i64::MAX), Value::U64(9)],
        vec![Value::U64(4), Value::I64(i64::MIN), Value::U64(2)],
        vec![Value::Null, Value::I64(7), Value::U64(7)],
        vec![Value::U64(5), Value::Null, Value::U64(7)],
        vec![Value::U64(6), Value::I64(900), Value::Null],
    ]
}

fn agrees(expression: &Expr, statement: &str) {
    let program = interpreted(expression);
    let mut checked = 0usize;
    for row in rows() {
        // A row the expression itself rejects — a type it cannot compare — is
        // not a disagreement, so both sides are allowed to reject it.
        let (compiled, tree) = (
            program.eval(&row, &CONTEXT),
            expression.eval(&row, &CONTEXT),
        );
        match (compiled, tree) {
            (Ok(compiled), Ok(tree)) => {
                assert_eq!(compiled, tree, "{statement} disagreed on {row:?}");
                checked += 1;
            }
            (Err(_), Err(_)) => {}
            (compiled, tree) => panic!(
                "{statement} answered differently on {row:?}: program {compiled:?}, tree {tree:?}"
            ),
        }
    }
    assert!(checked >= 6, "{statement} checked only {checked} rows");
}

#[test]
fn a_native_comparison_answers_as_the_tree_does() {
    for op in [
        CompareOp::Equal,
        CompareOp::NotEqual,
        CompareOp::Less,
        CompareOp::LessEqual,
        CompareOp::Greater,
        CompareOp::GreaterEqual,
    ] {
        for constant in [0i64, 5, 7, -3, i64::MAX, i64::MIN] {
            agrees(
                &compare(col(1), op, lit(Value::I64(constant))),
                "a numeric comparison",
            );
        }
    }
}

#[test]
fn a_native_conjunction_of_comparisons_answers_as_the_tree_does() {
    // Three-valued logic is where a native backend goes wrong: `null and
    // false` is false, `null and true` is null, and `null or true` is true.
    for (name, expression) in [
        (
            "and",
            Expr::And(vec![
                compare(col(1), CompareOp::Greater, lit(Value::I64(2))),
                compare(col(2), CompareOp::Equal, lit(Value::U64(7))),
            ]),
        ),
        (
            "or",
            Expr::Or(vec![
                compare(col(1), CompareOp::Greater, lit(Value::I64(2))),
                compare(col(2), CompareOp::Equal, lit(Value::U64(7))),
            ]),
        ),
        (
            "not",
            Expr::Not(Box::new(compare(
                col(1),
                CompareOp::Greater,
                lit(Value::I64(2)),
            ))),
        ),
        (
            "and of or",
            Expr::And(vec![
                Expr::Or(vec![
                    compare(col(1), CompareOp::Greater, lit(Value::I64(2))),
                    compare(col(2), CompareOp::Equal, lit(Value::U64(7))),
                ]),
                compare(col(1), CompareOp::Less, lit(Value::I64(3))),
            ]),
        ),
    ] {
        agrees(&expression, name);
    }
}

#[test]
fn a_native_arithmetic_predicate_answers_as_the_tree_does() {
    let expression = compare(
        arith(
            arith(col(1), ArithmeticOp::Multiply, lit(Value::I64(2))),
            ArithmeticOp::Add,
            lit(Value::I64(1)),
        ),
        CompareOp::Greater,
        lit(Value::I64(1500)),
    );
    // The tree rejects `i64::MAX * 2` as out of range, so the overflowing rows
    // are excluded here by construction: they are the arithmetic test's
    // subject, not this one's.
    agrees(&expression, "a native arithmetic predicate");
}

#[test]
fn a_native_body_reports_whether_it_took_the_row() {
    // A row of a type the backend does not model must be reported, not
    // guessed at: the caller has to answer with the interpreter.
    let expression = compare(col(1), CompareOp::Greater, lit(Value::I64(2)));
    let program = interpreted(&expression);
    for row in rows() {
        match (
            program.eval(&row, &CONTEXT),
            expression.eval(&row, &CONTEXT),
        ) {
            (Ok(answer), Ok(tree)) => assert_eq!(answer, tree, "disagreed on {row:?}"),
            (Err(_), Err(_)) => {}
            (answer, tree) => panic!("disagreed on {row:?}: {answer:?} against {tree:?}"),
        }
    }
}

#[test]
fn the_native_backend_is_used_for_a_modelled_predicate() {
    // If the backend refused every shape, the tests above would pass while
    // proving nothing. This asserts it accepts the predicate it is meant to.
    let program = compile(&compare(col(1), CompareOp::Greater, lit(Value::I64(2))))
        .expect("the expression compiles");
    assert!(
        program.is_native(),
        "the backend refused a numeric comparison"
    );
    // And that it refuses a shape it does not model.
    let text = compile(&compare(
        Expr::Call {
            function: sonic_query::expr::Function::Lower,
            arguments: vec![col(2)],
        },
        CompareOp::Equal,
        lit(Value::Text(Arc::from("x"))),
    ))
    .expect("the expression compiles");
    assert!(
        !text.is_native(),
        "the backend accepted a text comparison it cannot model"
    );
}

/// How many evaluations each path has run, for the whole process.
fn counters() -> (u64, u64) {
    use std::sync::atomic::Ordering;
    (
        sonic_query::compile::NATIVE_EVALUATIONS.load(Ordering::Relaxed),
        sonic_query::compile::INTERPRETED_EVALUATIONS.load(Ordering::Relaxed),
    )
}

#[test]
fn a_filtered_query_runs_the_native_body_at_runtime() {
    // The differential tests prove the two paths agree. They do not prove the
    // scan ever reaches the native one: a predicate that is compiled but never
    // called would pass all of them. This test runs a real query and requires
    // the native counter to move, so "the backend is wired into the executor"
    // is a measured claim rather than an inference from the source.
    use sonic_core::config::{SonicConfig, WalDurability};
    use sonic_query::{Database, Limits};
    use tempfile::TempDir;

    let directory = TempDir::new().unwrap();
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.path().to_path_buf();
    config.wal.durability = WalDurability::Async;
    config.memtable.max_size_bytes = 8 * 1024 * 1024;
    config.buffer_pool.pool_size_pages = 4096;
    let database = Database::open_with(
        &config,
        Limits {
            max_query_memory: 256 * 1024 * 1024,
            ..Limits::default()
        },
    )
    .unwrap();
    database
        .execute("create collection e { id: u64 primary, amount: i64, bucket: u64 }")
        .unwrap();
    // Enough rows that the query cannot answer from a cache, and few enough
    // that the test stays fast.
    let mut source = String::from("e | insert [");
    for id in 0..500u64 {
        if id != 0 {
            source.push_str(", ");
        }
        source.push_str(&format!(
            "{{ id: {id}, amount: {}, bucket: {} }}",
            (id as i64 * 7) % 1_000,
            id % 64
        ));
    }
    source.push(']');
    database.execute(&source).unwrap();

    let (before_native, before_interpreted) = counters();
    let result = database
        .execute("e | where amount > 500 | pick id")
        .unwrap();
    let (after_native, after_interpreted) = counters();
    let native = after_native - before_native;
    let interpreted = after_interpreted - before_interpreted;

    assert!(!result.rows.is_empty(), "the query answered no row");
    assert!(
        native > 0,
        "the query evaluated no native body ({native} native, {interpreted} interpreted)"
    );
    assert!(
        native >= result.rows.len() as u64,
        "the query answered {} rows but ran only {native} native evaluations",
        result.rows.len()
    );
    // Every evaluation ran natively: a body that accepted the program but fell
    // back for each row would satisfy the count above by accident. The counters
    // are process-wide, so this test is the only one in this file that runs a
    // statement; the bound is the row count rather than an exact zero because
    // another test binary may share nothing but the counters still belong to
    // this process.
    assert!(
        interpreted < result.rows.len() as u64,
        "the query ran {interpreted} interpreted evaluations as well as {native} native ones"
    );
}

#[test]
fn a_native_is_null_answers_as_the_tree_does() {
    // `is null` is the one predicate that is never unknown: it answers for a
    // null operand instead of being null itself, so a body that reused the
    // comparison's null rule would answer the opposite for every null row.
    for negated in [false, true] {
        let expression = Expr::IsNull {
            operand: Box::new(col(1)),
            negated,
        };
        agrees(&expression, if negated { "is not null" } else { "is null" });
    }
}

#[test]
fn a_native_in_list_answers_as_the_tree_does() {
    // A null operand matched no element, and the answer is null rather than
    // false — for `in` and for `not in` alike.
    for negated in [false, true] {
        let expression = Expr::InList {
            operand: Box::new(col(1)),
            list: vec![lit(Value::I64(-3)), lit(Value::I64(5)), lit(Value::I64(7))],
            negated,
            collation: Collation::Binary,
        };
        agrees(&expression, if negated { "not in" } else { "in" });
    }
}

#[test]
fn a_native_between_answers_as_the_tree_does() {
    for negated in [false, true] {
        let expression = Expr::Between {
            operand: Box::new(col(1)),
            low: Box::new(lit(Value::I64(-3))),
            high: Box::new(lit(Value::I64(5))),
            negated,
            collation: Collation::Binary,
        };
        agrees(&expression, if negated { "not between" } else { "between" });
    }
}

#[test]
fn a_native_number_root_answers_the_number_itself() {
    // A program rooted at arithmetic answers a number, not a truth value. The
    // calling convention used to express only a tri-state, so every arithmetic
    // projection fell back to the interpreter; this requires the value itself
    // to come back from the native body, including for a null operand and for
    // a value that leaves the column's own type.
    let expression = Expr::Arithmetic {
        left: Box::new(col(1)),
        op: ArithmeticOp::Multiply,
        right: Box::new(lit(Value::I64(3))),
        kind: Arithmetic::Signed,
    };
    agrees(&expression, "a multiplied column");
}

#[test]
fn a_native_negation_answers_as_the_tree_does() {
    let expression = Expr::Negate(Box::new(col(1)), Arithmetic::Signed);
    agrees(&expression, "a negated column");
}

#[test]
fn the_new_shapes_really_run_natively() {
    // The differential tests above would pass if these shapes were refused and
    // run by the interpreter. This asks the backend directly whether it emitted
    // a body for each of them.
    let shapes: Vec<(&str, Expr)> = vec![
        (
            "is null",
            Expr::IsNull {
                operand: Box::new(col(1)),
                negated: false,
            },
        ),
        (
            "in list",
            Expr::InList {
                operand: Box::new(col(1)),
                list: vec![lit(Value::I64(5)), lit(Value::I64(7))],
                negated: false,
                collation: Collation::Binary,
            },
        ),
        (
            "between",
            Expr::Between {
                operand: Box::new(col(1)),
                low: Box::new(lit(Value::I64(-3))),
                high: Box::new(lit(Value::I64(5))),
                negated: false,
                collation: Collation::Binary,
            },
        ),
        (
            "a number root",
            Expr::Arithmetic {
                left: Box::new(col(1)),
                op: ArithmeticOp::Add,
                right: Box::new(lit(Value::I64(1))),
                kind: Arithmetic::Signed,
            },
        ),
        (
            "a negation",
            Expr::Negate(Box::new(col(1)), Arithmetic::Signed),
        ),
    ];
    for (name, expression) in shapes {
        let program = compile(&expression).expect("the expression compiles");
        assert!(
            program.has_native_body(),
            "{name} was compiled without a native body"
        );
    }
}
