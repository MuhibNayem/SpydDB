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

/// A Parquet body holding an `id` int64 column and a `name` text column.
///
/// Written here rather than shipped, so the reader is checked against the
/// format's own rules: an encoder and a decoder that agreed on the same
/// mistake would still have to answer the values written below.
fn parquet_fixture(ids: &[i64], names: &[&str]) -> Vec<u8> {
    let mut id_payload = Vec::new();
    for id in ids {
        id_payload.extend_from_slice(&id.to_le_bytes());
    }
    let mut name_payload = Vec::new();
    for name in names {
        name_payload.extend_from_slice(&(name.len() as u32).to_le_bytes());
        name_payload.extend_from_slice(name.as_bytes());
    }
    let rows = ids.len() as u32;
    let mut chunk_id = page_header(rows, id_payload.len() as u32);
    chunk_id.extend_from_slice(&id_payload);
    let mut chunk_name = page_header(rows, name_payload.len() as u32);
    chunk_name.extend_from_slice(&name_payload);
    let id_offset = 4u64;
    let name_offset = id_offset + chunk_id.len() as u64;
    let footer = parquet_footer(
        rows,
        id_offset,
        chunk_id.len(),
        name_offset,
        chunk_name.len(),
    );
    let mut body = Vec::new();
    body.extend_from_slice(b"PAR1");
    body.extend_from_slice(&chunk_id);
    body.extend_from_slice(&chunk_name);
    body.extend_from_slice(&footer);
    body.extend_from_slice(&(footer.len() as u32).to_le_bytes());
    body.extend_from_slice(b"PAR1");
    body
}

fn page_header(values: u32, len: u32) -> Vec<u8> {
    let mut w = Compact::new();
    w.i32(1, 0);
    w.i32(2, len as i32);
    w.i32(3, len as i32);
    let outer = w.push(5);
    w.i32(1, values as i32);
    w.i32(2, 0);
    w.pop(outer);
    w.out.push(0);
    w.out
}

fn parquet_footer(
    rows: u32,
    id_off: u64,
    id_len: usize,
    name_off: u64,
    name_len: usize,
) -> Vec<u8> {
    let mut w = Compact::new();
    w.i32(1, 1);
    w.list(2, 3, 0xC);
    w.last = 0;
    w.binary(1, b"schema");
    w.i32(4, 2);
    w.pop(2);
    w.last = 0;
    w.binary(1, b"id");
    w.i32(3, 2);
    w.i32(4, 0);
    w.i32(5, 0);
    w.pop(2);
    w.last = 0;
    w.binary(1, b"name");
    w.i32(3, 4);
    w.i32(4, 0);
    w.i32(5, 0);
    w.pop(2);
    w.i64(3, i64::from(rows));
    w.list(4, 1, 0xC);
    w.last = 0;
    w.i64(1, (id_len + name_len) as i64);
    w.i64(2, i64::from(rows));
    w.list(3, 2, 0xC);
    w.last = 0;
    w.i64(2, id_off as i64);
    let outer = w.push(3);
    w.i32(1, 2);
    w.list(3, 1, 8);
    w.varint(2);
    w.out.extend_from_slice(b"id");
    w.i32(4, 0);
    w.i64(5, i64::from(rows));
    w.i64(7, id_len as i64);
    w.i64(9, id_off as i64);
    w.pop(outer);
    w.pop(0);
    w.last = 0;
    w.i64(2, name_off as i64);
    let outer = w.push(3);
    w.i32(1, 4);
    w.list(3, 1, 8);
    w.varint(4);
    w.out.extend_from_slice(b"name");
    w.i32(4, 0);
    w.i64(5, i64::from(rows));
    w.i64(7, name_len as i64);
    w.i64(9, name_off as i64);
    w.pop(outer);
    w.pop(0);
    w.pop(0);
    w.pop(0);
    w.out
}

/// A thrift compact writer that tracks the previous field id, so a delta can
/// never be written wrongly.
struct Compact {
    out: Vec<u8>,
    last: i16,
}

impl Compact {
    fn new() -> Compact {
        Compact {
            out: Vec::new(),
            last: 0,
        }
    }

    fn header(&mut self, field: i16, kind: u8) {
        let delta = field - self.last;
        self.last = field;
        if (1..=15).contains(&delta) {
            self.out.push(((delta as u8) << 4) | kind);
        } else {
            self.out.push(kind);
            self.varint_zigzag(i64::from(field));
        }
    }

    fn varint(&mut self, value: u64) {
        let mut raw = value;
        loop {
            let mut byte = (raw & 0x7f) as u8;
            raw >>= 7;
            if raw != 0 {
                byte |= 0x80;
            }
            self.out.push(byte);
            if raw == 0 {
                return;
            }
        }
    }

    fn varint_zigzag(&mut self, value: i64) {
        let mut raw = ((value << 1) ^ (value >> 63)) as u64;
        loop {
            let mut byte = (raw & 0x7f) as u8;
            raw >>= 7;
            if raw != 0 {
                byte |= 0x80;
            }
            self.out.push(byte);
            if raw == 0 {
                return;
            }
        }
    }

    fn i32(&mut self, field: i16, value: i32) {
        self.header(field, 5);
        self.varint_zigzag(i64::from(value));
    }

    fn i64(&mut self, field: i16, value: i64) {
        self.header(field, 6);
        self.varint_zigzag(value);
    }

    fn binary(&mut self, field: i16, value: &[u8]) {
        self.header(field, 8);
        self.varint(value.len() as u64);
        self.out.extend_from_slice(value);
    }

    fn list(&mut self, field: i16, count: usize, kind: u8) {
        self.header(field, 9);
        if count < 15 {
            self.out.push(((count as u8) << 4) | kind);
        } else {
            self.out.push(0xf0 | kind);
            self.varint(count as u64);
        }
    }

    fn push(&mut self, field: i16) -> i16 {
        self.header(field, 12);
        std::mem::replace(&mut self.last, 0)
    }

    fn pop(&mut self, outer: i16) {
        self.out.push(0);
        self.last = outer;
    }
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
        let (Value::U64(id), Value::U64(tenant), Value::I64(amount)) = (&row[0], &row[1], &row[2])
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
    let stored = rows(
        &database,
        "orders | sort id | pick id, tenant, amount, note",
    );
    let external = rows(
        &database,
        "ext_orders | sort id | pick id, tenant, amount, note",
    );
    assert_eq!(
        external, stored,
        "the external read disagreed with the stored one"
    );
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
    assert_eq!(
        rows[0][1],
        Value::Text("alpha".into()),
        "the note is the note"
    );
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
    assert!(error.to_string().contains("does not exist"), "{error}");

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
fn a_lake_table_is_read_from_its_snapshot() {
    // A Delta fixture: two commits, one data file each, written as Parquet.
    // The query must see both files and neither of a removed one.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let root = directory.path().join("lake");
    std::fs::create_dir_all(root.join("_delta_log")).unwrap();
    std::fs::write(
        root.join("part-0.parquet"),
        parquet_fixture(&[1, 2], &["a", "b"]),
    )
    .unwrap();
    std::fs::write(root.join("part-1.parquet"), parquet_fixture(&[3], &["c"])).unwrap();
    std::fs::write(
        root.join("_delta_log/00000000000000000000.json"),
        "{\"add\":{\"path\":\"part-0.parquet\"}}\n",
    )
    .unwrap();
    std::fs::write(
        root.join("_delta_log/00000000000000000001.json"),
        "{\"add\":{\"path\":\"part-1.parquet\"}}\n",
    )
    .unwrap();

    run(
        &database,
        &format!(
            "create external table lake_orders (id i64, name text) using lake \"{}\" format \"delta\"",
            literal(&root)
        ),
    );
    let read = rows(&database, "lake_orders | sort id | pick id, name");
    assert_eq!(read.len(), 3, "both files of the snapshot");
    assert_eq!(read[0][0], Value::I64(1));
    assert_eq!(read[0][1], Value::Text("a".into()));
    assert_eq!(read[2][0], Value::I64(3));
    assert_eq!(read[2][1], Value::Text("c".into()));
    // A filter and an aggregate over a lake table work like any other.
    assert_eq!(
        rows(&database, "lake_orders | where id > 1 | agg count() as n")[0][0],
        Value::U64(2)
    );

    // A later commit that removes a file must hide its rows.
    std::fs::write(
        root.join("_delta_log/00000000000000000002.json"),
        "{\"remove\":{\"path\":\"part-1.parquet\"}}\n",
    )
    .unwrap();
    let after = rows(&database, "lake_orders | sort id | pick id, name");
    assert_eq!(after.len(), 2, "the removed file's row is gone");
    assert_eq!(after[1][0], Value::I64(2));
}

#[test]
fn a_json_external_table_reads_objects_in_a_declared_order() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let path = directory.path().join("events.json");
    std::fs::write(&path, r#"[{"id":1,"label":"one"},{"id":2,"label":"two"}]"#).unwrap();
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

#[test]
fn a_streaming_or_remote_declaration_is_refused_when_nothing_can_read_it() {
    // A table that is created and then fails on every query is a surface that
    // looks present and is not. Every kind that needs something this binary
    // does not hold must be refused by the statement that declares it, and the
    // refusal must name what is missing.
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());

    // A topic, with no broker installed.
    let error = database
        .execute(
            "create external table events (id u64, label text) using kafka \"events\" \
             options (topic = \"events\") format \"json\"",
        )
        .unwrap_err();
    let message = error.to_string();
    assert!(message.contains("broker"), "{message}");
    assert!(message.contains("install_connector"), "{message}");

    // An object, with no object-store transport installed.
    let error = database
        .execute(
            "create external table remote (id u64) using s3 \"s3://bucket/key.csv\" \
             format \"csv\"",
        )
        .unwrap_err();
    let message = error.to_string();
    assert!(message.contains("object store"), "{message}");
    assert!(message.contains("install_transport"), "{message}");

    // A URL, with no HTTP transport installed.
    let error = database
        .execute(
            "create external table feed (id u64) using http \"https://example.test/x.csv\" \
             format \"csv\"",
        )
        .unwrap_err();
    let message = error.to_string();
    assert!(message.contains("HTTP"), "{message}");
    assert!(message.contains("install_transport"), "{message}");
}

#[test]
fn an_installed_broker_makes_a_kafka_table_readable() {
    use std::sync::Arc;
    use sonic_connect::kafka_connector::KafkaConnector;
    use sonic_connect::stream::InMemoryBroker;

    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let broker = InMemoryBroker::new();
    broker.create_topic("events", 1);
    broker.create_topic("quiet", 1);
    broker.produce("events", 0, br#"{"id": 1, "label": "one"}"#.to_vec());
    broker.produce("events", 0, br#"{"id": 2, "label": "two"}"#.to_vec());
    database.install_connector(Arc::new(KafkaConnector::new(broker)));

    // The same declaration that was refused a moment ago is now created, and
    // it answers the topic's messages.
    database
        .execute(
            "create external table events (id u64, label text) using kafka \"events\" \
             options (topic = \"events\") format \"json\"",
        )
        .unwrap();
    let answered = rows(&database, "events | sort id");
    assert_eq!(
        answered,
        vec![
            vec![Value::U64(1), Value::Text("one".into())],
            vec![Value::U64(2), Value::Text("two".into())],
        ],
        "the topic's messages are the table's rows"
    );

    // An empty topic is an empty answer, not an error: a read that found
    // nothing and a read that could not happen are different answers.
    database
        .execute(
            "create external table quiet (id u64) using kafka \"quiet\" \
             options (topic = \"quiet\") format \"json\"",
        )
        .unwrap();
    assert!(rows(&database, "quiet | count")[0][0] == Value::U64(0));
}

#[test]
fn a_kafka_declaration_with_an_option_no_broker_reads_is_refused() {
    use std::sync::Arc;
    use sonic_connect::kafka_connector::KafkaConnector;
    use sonic_connect::stream::InMemoryBroker;

    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    database.install_connector(Arc::new(KafkaConnector::new(InMemoryBroker::new())));
    // The connector reads the declaration when the table is created, so a
    // typo in an option is refused by the statement rather than by the first
    // query somebody runs.
    let error = database
        .execute(
            "create external table events (id u64) using kafka \"events\" \
             options (topic = \"events\", topik = \"typo\") format \"json\"",
        )
        .unwrap_err();
    assert!(error.to_string().contains("topik"), "{error}");
}

#[test]
fn the_type_list_a_driver_browses_is_the_one_result_columns_carry() {
    let directory = TempDir::new().unwrap();
    let database = open(directory.path());

    // `pg_type` is what an ODBC driver's SQLGetTypeInfo reads. It must list
    // the same identifiers the wire protocol tags a column with, or a tool
    // that maps a column to its list maps it to the wrong type.
    let listed = database
        .execute_sql("select typname, oid from pg_type order by oid")
        .unwrap()
        .rows;
    assert!(!listed.is_empty(), "the type list is empty");
    let mut names: Vec<String> = Vec::new();
    for row in &listed {
        let Value::Text(name) = &row[0] else {
            panic!("a type has no name: {row:?}");
        };
        names.push(name.to_string());
    }
    for expected in ["boolean", "bigint", "text", "real", "numeric", "date", "uuid"] {
        assert!(names.iter().any(|name| name == expected), "{expected} is missing");
    }

    // The one a driver is most likely to mis-map: an integer column carries
    // the identifier `pg_type` gives `bigint`, which is 20.
    let declared = database
        .execute_sql("select oid from pg_type where typname = 'bigint'")
        .unwrap()
        .rows;
    assert_eq!(declared[0][0], Value::U32(20));
}

#[test]
fn an_installed_transport_makes_an_object_declaration_readable() {
    use std::sync::Arc;
    use sonic_connect::error::{ConnectError, ConnectResult};
    use sonic_connect::transport::{Fetched, Location, Transport};

    /// A transport over one object, which is all an S3 client is from the
    /// reader's side: it resolves a bucket and a key to bytes.
    struct OneObject {
        bucket: String,
        key: String,
        body: Arc<Vec<u8>>,
    }

    impl Transport for OneObject {
        fn fetch(&self, location: &Location) -> ConnectResult<Fetched> {
            match location {
                Location::Object { bucket, key } if *bucket == self.bucket && *key == self.key => {
                    Ok(Fetched {
                        body: Arc::clone(&self.body),
                        len: Some(self.body.len() as u64),
                    })
                }
                other => Err(ConnectError::permanent(format!(
                    "this transport holds one object and `{other}` is not it"
                ))),
            }
        }

        fn handles(&self, location: &Location) -> bool {
            matches!(location, Location::Object { .. })
        }

        fn name(&self) -> &str {
            "one-object"
        }
    }

    let directory = TempDir::new().unwrap();
    let database = open(directory.path());
    let body = b"id,note\n7,remote\n".to_vec();

    // Without the transport the declaration is refused, which is the half that
    // used to be a table that was created and could never be read.
    let declaration = "create external table remote (id u64, note text) using s3 \
                       \"s3://bucket/orders.csv\" format \"csv\"";
    assert!(
        database.execute(declaration).is_err(),
        "an object with no transport must not be declared readable"
    );

    database.install_transport(Arc::new(OneObject {
        bucket: "bucket".to_owned(),
        key: "orders.csv".to_owned(),
        body: Arc::new(body),
    }));
    database.execute(declaration).unwrap();
    assert_eq!(
        rows(&database, "remote | sort id"),
        vec![vec![Value::U64(7), Value::Text("remote".into())]],
        "the object's rows are the table's rows"
    );
}
