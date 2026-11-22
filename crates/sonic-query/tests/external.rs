//! An external table answers what the same rows stored inline answer.
//!
//! Every test here writes a file, declares a table over it, and compares the
//! query's rows to the rows of a collection holding the same values. A
//! declaration that read the wrong column, coerced a value wrongly, or answered
//! a different number of rows fails the comparison rather than a count.

use std::path::Path;

use sonic_core::config::SonicConfig;
use sonic_core::types::datum::Value;
use sonic_query::Database;
use tempfile::TempDir;

/// A path as a SQL string literal, with backslashes escaped.
///
/// The lexer treats `\\` as one backslash, so a path has to be written the way
/// any SQL user writes one.
fn literal(path: &Path) -> String {
    path.display().to_string().replace('\\', "\\\\")
}

fn open(directory: &Path) -> Database {
    let mut config = SonicConfig::default();
    config.storage.data_dir = directory.to_path_buf();
    Database::open(&config).unwrap()
}

fn run(database: &Database, source: &str) -> sonic_query::QueryResult {
    database
        .execute(source)
        .unwrap_or_else(|error| panic!("{source}: {error}"))
}

fn rows(database: &Database, source: &str) -> Vec<Vec<Value>> {
    run(database, source).rows
}

/// A CSV of the same rows a collection holds, so a query over each can be
/// compared value by value.
fn fixture(directory: &Path) -> (std::path::PathBuf, Vec<Vec<Value>>) {
    let path = directory.join("orders.csv");
    let text = "id,tenant,amount,note\n\
                1,7,10,alpha\n\
                2,7,20,beta\n\
                3,8,30,\n\
                4,8,40,delta\n\
                5,7,50,epsilon\n";
    std::fs::write(&path, text).unwrap();
    let rows = vec![
        vec![
            Value::U64(1),
            Value::U64(7),
            Value::I64(10),
            Value::Text("alpha".into()),
        ],
        vec![
            Value::U64(2),
            Value::U64(7),
            Value::I64(20),
            Value::Text("beta".into()),
        ],
        // An empty CSV field is null, which is what the stored row holds.
        vec![Value::U64(3), Value::U64(8), Value::I64(30), Value::Null],
        vec![
            Value::U64(4),
            Value::U64(8),
            Value::I64(40),
            Value::Text("delta".into()),
        ],
        vec![
            Value::U64(5),
            Value::U64(7),
            Value::I64(50),
            Value::Text("epsilon".into()),
        ],
    ];
    (path, rows)
}

#[test]
fn a_csv_external_table_answers_the_rows_a_collection_of_the_same_values_does() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let (path, expected) = fixture(directory.path());

    // The same rows, stored.
    run(
        &database,
        "create collection orders { id: u64 primary, tenant: u64, amount: i64, \
         note: text nullable }",
    );
    for row in &expected {
        let (Value::U64(id), Value::U64(tenant), Value::I64(amount)) =
            (&row[0], &row[1], &row[2])
        else {
            panic!("the fixture changed shape");
        };
        let note = match &row[3] {
            Value::Null => "null".to_owned(),
            Value::Text(text) => format!("\"{text}\""),
            other => panic!("not a note: {other:?}"),
        };
        run(
            &database,
            &format!(
                "orders | insert {{ id: {id}, tenant: {tenant}, amount: {amount}, note: {note} }}"
            ),
        );
    }

    // The same rows, external.
    run(
        &database,
        &format!(
            "create external table ext_orders (id u64, tenant u64, amount i64, note text) using file \"{}\" format \"csv\"",
            literal(&path)
        ),
    );

    // Every column, in declared order.
    let stored = rows(&database, "orders | sort id | pick id, tenant, amount, note");
    let external = rows(
        &database,
        "ext_orders | sort id | pick id, tenant, amount, note",
    );
    assert_eq!(external, stored, "the external read disagreed with the stored one");
    assert_eq!(external.len(), 5, "five rows");
    assert_eq!(external[2][3], Value::Null, "the empty note stayed null");

    // A filter pushes nothing down but must still select the same rows.
    assert_eq!(
        rows(&database, "ext_orders | where tenant == 7 | pick id"),
        rows(&database, "orders | where tenant == 7 | pick id"),
    );
    // An aggregate over the external rows.
    let external_total = rows(&database, "ext_orders | agg count() as n, sum(amount) as t");
    let stored_total = rows(&database, "orders | agg count() as n, sum(amount) as t");
    assert_eq!(external_total, stored_total);
    assert_eq!(external_total[0][0], Value::U64(5));
    assert_eq!(external_total[0][1], Value::I64(150));
}

#[test]
fn a_column_the_declaration_leaves_out_is_never_read() {
    // A declaration names the columns it wants, in its own order. `note` is
    // last in the file and first in the declaration, so a reader that went by
    // position would put the note in the id.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let (path, _) = fixture(directory.path());
    run(
        &database,
        &format!(
            "create external table reordered (note text, id u64) using file \"{}\" format \"csv\"",
            literal(&path)
        ),
    );
    let rows = rows(&database, "reordered | sort id | pick id, note");
    assert_eq!(rows.len(), 5);
    assert_eq!(rows[0][0], Value::U64(1), "the id is the id");
    assert_eq!(rows[0][1], Value::Text("alpha".into()), "the note is the note");
    assert_eq!(rows[2][1], Value::Null, "the third note is null");
}

#[test]
fn a_declaration_that_cannot_be_honoured_is_refused_when_it_is_created() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());

    // A path that does not exist: refused now, not at the first query.
    let missing = directory.path().join("absent.csv");
    let error = database
        .execute(&format!(
            "create external table gone (id u64) using file \"{}\" format \"csv\"",
            missing.display()
        ))
        .unwrap_err();
    assert!(
        error.to_string().contains("does not exist"),
        "{error}"
    );

    // A connector this build does not have.
    let error = database
        .execute("create external table bad (id u64) using ftp \"/x\" format \"csv\"")
        .unwrap_err();
    assert!(error.to_string().contains("not a connector"), "{error}");

    // A declaration with no column.
    let error = database
        .execute("create external table empty () using file \"/x\" format \"csv\"")
        .unwrap_err();
    assert!(!error.to_string().is_empty());
}

#[test]
fn a_declaration_reading_a_column_the_file_lacks_is_an_error_not_a_null() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let (path, _) = fixture(directory.path());
    // The declaration names a column the file does not hold, and that is
    // refused when the table is created rather than by the first query.
    let error = database
        .execute(&format!(
            "create external table wrong (id u64, absent text) using file \"{}\" format \"csv\"",
            literal(&path)
        ))
        .unwrap_err();
    assert!(error.to_string().contains("absent"), "{error}");
}

#[test]
fn an_external_table_is_one_name_across_collections_views_and_itself() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let (path, _) = fixture(directory.path());
    run(&database, "create collection taken { id: u64 primary }");
    let error = database
        .execute(&format!(
            "create external table taken (id u64) using file \"{}\" format \"csv\"",
            literal(&path)
        ))
        .unwrap_err();
    assert!(error.to_string().contains("exists already"), "{error}");
}

#[test]
fn an_external_table_is_dropped_by_name_and_survives_a_reopen() {
    let directory = TempDir::new().unwrap();
    let (path, _) = fixture(directory.path());
    {
        let database = open(directory.path());
        run(
            &database,
            &format!(
                "create external table durable (id u64, tenant u64, amount i64, note text) using file \"{}\" format \"csv\"",
                literal(&path)
            ),
        );
        assert_eq!(rows(&database, "durable | pick id").len(), 5);
    }
    // The declaration is in the catalog, so a reopen reads it without the
    // statement being repeated.
    {
        let database = open(directory.path());
        assert_eq!(
            rows(&database, "durable | pick id").len(),
            5,
            "the declaration did not survive a reopen"
        );
        run(&database, "drop external table durable");
        let error = database.execute("durable | pick id").unwrap_err();
        assert!(!error.to_string().is_empty(), "a dropped table still reads");
    }
}

#[test]
fn an_external_table_is_explained_as_the_declaration_it_is() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let (path, _) = fixture(directory.path());
    run(
        &database,
        &format!(
            "create external table shown (id u64, tenant u64, amount i64, note text) using file \"{}\" format \"csv\"",
            literal(&path)
        ),
    );
    let plan = run(&database, "explain shown | pick id");
    // The plan is one line of text; the table it names must be the external
    // declaration rather than a scan of stored rows.
    let text = plan
        .rows
        .iter()
        .filter_map(|row| match row.first() {
            Some(Value::Text(text)) => Some(text.to_string()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        text.contains("external") && text.contains("shown"),
        "the plan does not name the external table: {text}"
    );
}

#[test]
fn a_json_external_table_reads_objects_in_a_declared_order() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let path = directory.path().join("events.json");
    std::fs::write(
        &path,
        r#"[{"id":1,"label":"one"},{"id":2,"label":"two"}]"#,
    )
    .unwrap();
    run(
        &database,
        &format!(
            "create external table events (label text, id u64) using file \"{}\" format \"json\"",
            literal(&path)
        ),
    );
    let rows = rows(&database, "events | sort id | pick id, label");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1][0], Value::U64(2));
    assert_eq!(rows[1][1], Value::Text("two".into()));
}
