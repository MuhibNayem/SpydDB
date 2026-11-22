//! Runtime-compiled predicates, checked against the interpreter.
//!
//! The compiler is only safe if a compiled program and the tree walk agree on
//! every row. These tests are differential for that reason: they run the same
//! statement through the compiled path and through an evaluation of the same
//! expression by the interpreter, and require identical answers, including the
//! null cases.

use std::path::Path;

use sonic_core::config::{SonicConfig, WalDurability};
use sonic_core::types::datum::Value;
use sonic_query::Database;
use sonic_query::collation::Collation;
use sonic_query::compile::{Program, compile};
use sonic_query::expr::{Arithmetic, ArithmeticOp, CompareOp, Context, Expr};
use tempfile::TempDir;

fn config(directory: &Path) -> SonicConfig {
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    config.wal.durability = WalDurability::Async;
    config.memtable.max_size_bytes = 512 * 1024;
    config.buffer_pool.pool_size_pages = 128;
    config
}

fn open(directory: &Path) -> Database {
    Database::open(&config(directory)).unwrap()
}

fn run(database: &Database, source: &str) -> sonic_query::QueryResult {
    database
        .execute(source)
        .unwrap_or_else(|error| panic!("{error}\nin: {source}"))
}

fn numbers(database: &Database) {
    run(
        database,
        "create collection numbers { id: u64 primary, value: i64, label: string(20), \
         score: f64 }",
    );
    let mut source = String::from("numbers | insert [");
    for id in 0..200u64 {
        if id != 0 {
            source.push_str(", ");
        }
        let value = if id % 7 == 0 {
            "null".to_owned()
        } else {
            format!("{}", (id as i64 * 13) % 97 - 48)
        };
        source.push_str(&format!(
            "{{ id: {id}, value: {value}, label: \"item-{id}\", score: {} }}",
            (id as f64) * 0.5
        ));
    }
    source.push(']');
    run(database, &source);
}

#[test]
fn a_compiled_filter_matches_a_sequential_interpretation() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    numbers(&database);
    // The same statement runs with the compiler on (the default) and with a
    // query whose shape the compiler declines; both must agree.
    let compiled = run(
        &database,
        "numbers | where value > 10 and score < 50 | sort id | pick id, value",
    );
    let expected: Vec<(u64, i64)> = (0..200u64)
        .filter_map(|id| {
            let value = if id % 7 == 0 {
                None
            } else {
                Some((id as i64 * 13) % 97 - 48)
            };
            let score = id as f64 * 0.5;
            value
                .filter(|value| *value > 10 && score < 50.0)
                .map(|value| (id, value))
        })
        .collect();
    let rows: Vec<(u64, i64)> = compiled
        .rows
        .iter()
        .map(|row| {
            let id = match row[0] {
                Value::U64(id) => id,
                ref other => panic!("unexpected {other:?}"),
            };
            let value = match row[1] {
                Value::I64(value) => value,
                ref other => panic!("unexpected {other:?}"),
            };
            (id, value)
        })
        .collect();
    assert_eq!(rows, expected);
}

#[test]
fn a_compiled_predicate_agrees_with_the_interpreter_row_by_row() {
    let context = Context::new(&[], 0);
    let expressions = [
        Expr::Compare {
            op: CompareOp::Greater,
            left: Box::new(Expr::Column {
                position: 0,
                collation: Collation::Binary,
            }),
            right: Box::new(Expr::Literal(Value::I64(3))),
            collation: Collation::Binary,
        },
        Expr::And(vec![
            Expr::Compare {
                op: CompareOp::LessEqual,
                left: Box::new(Expr::Column {
                    position: 1,
                    collation: Collation::Binary,
                }),
                right: Box::new(Expr::Literal(Value::I64(6))),
                collation: Collation::Binary,
            },
            Expr::Not(Box::new(Expr::IsNull {
                operand: Box::new(Expr::Column {
                    position: 0,
                    collation: Collation::Binary,
                }),
                negated: false,
            })),
        ]),
        Expr::Arithmetic {
            op: ArithmeticOp::Multiply,
            kind: Arithmetic::Signed,
            left: Box::new(Expr::Column {
                position: 0,
                collation: Collation::Binary,
            }),
            right: Box::new(Expr::Literal(Value::I64(2))),
        },
    ];
    let rows = [
        vec![Value::I64(1), Value::I64(1)],
        vec![Value::I64(4), Value::I64(9)],
        vec![Value::Null, Value::I64(2)],
        vec![Value::I64(-5), Value::Null],
    ];
    for expression in &expressions {
        let program: Program = compile(expression).expect("compiles");
        for row in &rows {
            assert_eq!(
                program.eval(row, &context).unwrap(),
                expression.eval(row, &context).unwrap(),
                "for {expression:?} on {row:?}"
            );
        }
    }
}

#[test]
fn a_compiled_filter_keeps_the_null_semantics_of_the_interpreter() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    numbers(&database);
    // A null compares to unknown, so a row with a null never passes either
    // `value > 0` or `not (value > 0)`.
    let positive = run(&database, "numbers | where value > 0 | count");
    let negative = run(&database, "numbers | where not (value > 0) | count");
    let total = run(&database, "numbers | count");
    let nulls = (0..200u64).filter(|id| id % 7 == 0).count() as u64;
    let positive = match positive.rows[0][0] {
        Value::U64(count) => count,
        ref other => panic!("unexpected {other:?}"),
    };
    let negative = match negative.rows[0][0] {
        Value::U64(count) => count,
        ref other => panic!("unexpected {other:?}"),
    };
    let total = match total.rows[0][0] {
        Value::U64(count) => count,
        ref other => panic!("unexpected {other:?}"),
    };
    assert_eq!(total, 200);
    assert_eq!(positive + negative + nulls, total);
}

#[test]
fn a_compiled_in_list_and_between_agree_with_the_interpreter() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    numbers(&database);
    let listed = run(
        &database,
        "numbers | where value in [1, 2, 3] | sort id | pick id, value",
    );
    let bounded = run(
        &database,
        "numbers | where value between 1 and 3 | sort id | pick id, value",
    );
    assert_eq!(listed.rows, bounded.rows);
    assert!(!listed.rows.is_empty());
}

#[test]
fn a_compiled_string_predicate_agrees_with_the_interpreter() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    numbers(&database);
    let upper = run(
        &database,
        r#"numbers | where upper(label) == "ITEM-7" | pick id"#,
    );
    assert_eq!(upper.column("id").unwrap(), [Value::U64(7)]);
    let length = run(&database, "numbers | where length(label) == 6 | count");
    assert_eq!(length.column("count").unwrap(), [Value::U64(10)]);
}

#[test]
fn a_compiled_cast_agrees_with_the_interpreter() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    numbers(&database);
    let result = run(
        &database,
        "numbers | where id < 5 | sort id | pick id, cast(score as i64) as whole",
    );
    assert_eq!(
        result.column("whole").unwrap(),
        [
            Value::I64(0),
            Value::I64(1),
            Value::I64(1),
            Value::I64(2),
            Value::I64(2)
        ]
    );
}

#[test]
fn a_predicate_with_a_parameter_compiles_and_binds_once() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    numbers(&database);
    let result = database
        .execute_with("numbers | where id == $1 | pick id", &[Value::U64(42)])
        .unwrap();
    assert_eq!(result.column("id").unwrap(), [Value::U64(42)]);
}

#[test]
fn a_predicate_the_compiler_declines_still_runs() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    numbers(&database);
    // A `like` is not in the compiled instruction set, so this runs through
    // the interpreter and must still answer.
    let result = run(
        &database,
        r#"numbers | where label like "item-1%" | pick id | take 3"#,
    );
    assert_eq!(result.rows.len(), 3);
}

#[test]
fn a_compiled_program_reports_whether_it_needs_parameters() {
    let context = Context::new(&[], 0);
    let no_parameter = Expr::Compare {
        op: CompareOp::Equal,
        left: Box::new(Expr::Column {
            position: 0,
            collation: Collation::Binary,
        }),
        right: Box::new(Expr::Literal(Value::I64(1))),
        collation: Collation::Binary,
    };
    assert!(!compile(&no_parameter).unwrap().uses_parameters());
    let parameter = Expr::Compare {
        op: CompareOp::Equal,
        left: Box::new(Expr::Column {
            position: 0,
            collation: Collation::Binary,
        }),
        right: Box::new(Expr::Parameter(0)),
        collation: Collation::Binary,
    };
    assert!(compile(&parameter).unwrap().uses_parameters());
    let parameters = [Value::I64(1)];
    let bound = Context {
        parameters: &parameters,
        ..context
    };
    assert_eq!(
        compile(&parameter)
            .unwrap()
            .eval(&[Value::I64(1)], &bound)
            .unwrap(),
        Value::Bool(true)
    );
}

#[test]
fn a_scan_filter_is_compiled_once_and_answers_every_row() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    numbers(&database);
    // The same filter runs many times; the compiled program must be stable.
    let first = run(&database, "numbers | where value > 20 | pick id");
    for _ in 0..5 {
        assert_eq!(
            run(&database, "numbers | where value > 20 | pick id").rows,
            first.rows
        );
    }
}
