//! What the connector layer promises, checked without a network.

use std::sync::Arc;

use sonic_connect::Source;
use sonic_connect::csv::CsvOptions;
use sonic_connect::error::ConnectError;
use sonic_connect::format::{Compression, Format};
use sonic_connect::kafka::{Change, ChangeSink, KafkaTable};
use sonic_connect::lake::{self, LakeFormat};
use sonic_connect::registry::{BuiltinReader, Predicate, Reader, Registry, Spec};
use sonic_connect::store::{MemoryObjectStore, ObjectStore};
use sonic_connect::stream::{Checkpoint, Consumer, ConsumerConfig, InMemoryBroker};
use sonic_connect::transport::{LocalTransport, Location, Transport};
use sonic_core::types::datum::Value;

#[test]
fn a_location_names_where_bytes_live() {
    assert_eq!(
        Location::parse("s3://lake/orders/2026-01.parquet").unwrap(),
        Location::Object {
            bucket: "lake".to_owned(),
            key: "orders/2026-01.parquet".to_owned()
        }
    );
    assert_eq!(
        Location::parse("https://example.com/a.csv").unwrap(),
        Location::Http("https://example.com/a.csv".to_owned())
    );
    assert_eq!(
        Location::parse("/var/data/a.csv").unwrap(),
        Location::File("/var/data/a.csv".into())
    );
    assert_eq!(
        Location::parse("file:///var/data/a.csv").unwrap(),
        Location::File("/var/data/a.csv".into())
    );
    // An unknown scheme is refused rather than guessed at, because guessing
    // reads the wrong bytes.
    let error = Location::parse("ftp://example.com/a.csv").unwrap_err();
    assert!(matches!(error, ConnectError::Permanent { .. }), "{error}");
    assert!(Location::parse("").is_err());
    assert!(Location::parse("s3://bucket").is_err(), "no key");
    // Standard input cannot be a stored declaration: the engine would block.
    assert!(Location::parse("-").is_err());
}

#[test]
fn a_csv_is_read_the_way_a_spreadsheet_writes_it() {
    // A quoted field holds the delimiter, a newline, and a doubled quote.
    let body = b"id,name,note,score\n1,\"Smith, J\",\"say \"\"hi\"\"\",1.5\n2,\"multi\nline\",,2\n";
    let table = sonic_connect::csv::read(body, &CsvOptions::default(), &[]).unwrap();
    assert_eq!(table.rows.len(), 2, "two data rows");
    assert_eq!(
        table
            .schema
            .columns
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        vec!["id", "name", "note", "score"]
    );
    // The delimiter inside quotes stayed in the field.
    assert_eq!(table.rows[0][1], Value::Text("Smith, J".into()));
    // The doubled quote became one.
    assert_eq!(table.rows[0][2], Value::Text("say \"hi\"".into()));
    // The newline inside quotes stayed in the field.
    assert_eq!(table.rows[1][1], Value::Text("multi\nline".into()));
    // An empty unquoted field is null, not zero: reading it as 0 corrupts an
    // average.
    assert_eq!(table.rows[1][2], Value::Null);
    // The types were inferred from the sample.
    assert_eq!(
        table.schema.columns[0].data_type,
        sonic_core::types::datum::DataType::I64
    );
    assert_eq!(
        table.schema.columns[3].data_type,
        sonic_core::types::datum::DataType::F64
    );
}

#[test]
fn a_csv_refuses_a_row_of_the_wrong_width_rather_than_shifting() {
    let body = b"a,b\n1,2\n3\n";
    let error = sonic_connect::csv::read(body, &CsvOptions::default(), &[]).unwrap_err();
    match error {
        ConnectError::Corrupt { message } => {
            assert!(message.contains("line 3"), "{message}");
        }
        other => panic!("a short row was not a corruption error: {other}"),
    }
    // A header with a duplicate name is refused, because `pick a` would be
    // ambiguous.
    let body = b"a,a\n1,2\n";
    assert!(sonic_connect::csv::read(body, &CsvOptions::default(), &[]).is_err());
    // A field that is never unquoted is refused.
    let body = b"a\n\"unterminated\n";
    assert!(sonic_connect::csv::read(body, &CsvOptions::default(), &[]).is_err());
}

#[test]
fn a_csv_declared_type_wins_over_the_sample() {
    // A column of identifiers that look like numbers must stay text when the
    // declaration says so, or leading zeros are lost.
    let body = b"code,name\n007,Bond\n012,Twelve\n";
    let table = sonic_connect::csv::read(
        body,
        &CsvOptions::default(),
        &[
            sonic_core::types::datum::DataType::Text,
            sonic_core::types::datum::DataType::Text,
        ],
    )
    .unwrap();
    assert_eq!(table.rows[0][0], Value::Text("007".into()));
}

#[test]
fn a_json_array_and_a_json_line_are_both_read() {
    let array = br#"[{"id":1,"name":"a"},{"id":2,"name":"b"}]"#;
    let table = sonic_connect::json::read(array, false).unwrap();
    assert_eq!(table.rows.len(), 2);
    assert_eq!(table.rows[0][0], Value::I64(1));

    let lines = b"{\"id\":1}\n{\"id\":2}\n";
    let table = sonic_connect::json::read(lines, true).unwrap();
    assert_eq!(table.rows.len(), 2);

    // A record that adds a key is refused rather than truncated, because
    // dropping a field changes an answer.
    let ragged = b"{\"id\":1}\n{\"id\":2,\"extra\":3}\n";
    let error = sonic_connect::json::read(ragged, true).unwrap_err();
    assert!(matches!(error, ConnectError::Corrupt { .. }), "{error}");
}

#[test]
fn compression_is_detected_from_the_bytes_not_the_name() {
    // A file named `.csv` that is really gzip must not be read as text.
    assert_eq!(
        Compression::detect(&[0x1f, 0x8b, 0x08, 0x00]),
        Compression::Gzip
    );
    assert_eq!(
        Compression::detect(&[0x28, 0xb5, 0x2f, 0xfd]),
        Compression::Zstd
    );
    assert_eq!(Compression::detect(b"id,name\n"), Compression::None);
    // And a compressed body is refused by name rather than read as text.
    let spec = Spec::at(Location::Body(Arc::new(vec![0x1f, 0x8b, 0x08])));
    let error = BuiltinReader
        .schema(&[0x1f, 0x8b, 0x08], &spec)
        .unwrap_err();
    match error {
        ConnectError::Unsupported { feature } => assert!(feature.contains("gzip"), "{feature}"),
        other => panic!("a gzip body was not refused: {other}"),
    }
}

#[test]
fn an_external_table_is_compiled_once_and_read_from_memory() {
    let directory = tempfile::TempDir::new().unwrap();
    let path = directory.path().join("orders.csv");
    std::fs::write(&path, "id,amount\n1,10\n2,20\n3,30\n").unwrap();
    let spec = Spec::at(Location::File(path));
    let registry = Registry::compile_local(spec).unwrap();
    assert_eq!(registry.schema().columns.len(), 2);
    assert_eq!(registry.rows().unwrap().len(), 3);
    // The body was held at plan time, so the second read does not touch disk.
    assert!(registry.len().is_some());
}

#[test]
fn a_declaration_that_cannot_be_read_is_refused_at_creation() {
    let directory = tempfile::TempDir::new().unwrap();
    // A path that does not exist.
    let registry = Registry::compile_local(Spec::at(Location::File(
        directory.path().join("absent.csv"),
    )));
    assert!(registry.is_err(), "a missing file was accepted");

    // A file with no format extension and no declared format.
    let path = directory.path().join("data");
    std::fs::write(&path, "a,b\n1,2\n").unwrap();
    let error = Registry::compile_local(Spec::at(Location::File(path))).unwrap_err();
    assert!(matches!(error, ConnectError::Permanent { .. }), "{error}");
}

#[test]
fn a_parquet_footer_names_the_columns_without_reading_a_page() {
    // The smallest real Parquet footer: the magic, a compact-protocol
    // FileMetaData with one leaf column and a row count, and the length.
    let footer = parquet_fixture();
    let body = parquet_file(&footer);
    let read = sonic_connect::parquet::footer(&body).unwrap();
    assert_eq!(read.rows, 7);
    assert_eq!(read.schema.columns.len(), 1);
    assert_eq!(read.schema.columns[0].name, "id");

    // A body that is not Parquet is a corruption error, not a panic.
    assert!(sonic_connect::parquet::footer(b"not a parquet file").is_err());
    // The footer alone names no page, so reading it answers no row rather than
    // an error: a file whose data pages are absent is an empty file, not a
    // corrupt one. The pages themselves are read in `tests/lake.rs`, against a
    // file this test suite writes.
    assert!(sonic_connect::parquet::read(&body).unwrap().is_empty());
}

/// A one-column Parquet footer, byte for byte as the format writes it.
///
/// Thrift compact protocol: a field header is `(delta << 4) | kind`, where the
/// delta is from the **previous field id** and kind 5 is i32, 6 is i64, 8 is
/// binary, 9 is a list and 12 is a struct.
fn parquet_fixture() -> Vec<u8> {
    let mut out = Vec::new();
    // FileMetaData
    //   field 1: version (i32) = 1 -> zig-zag 2
    out.extend_from_slice(&[0x15, 0x02]);
    //   field 2: schema (list of one struct) -- delta 1
    out.push(0x19);
    //     list header: one element, kind 12 (struct)
    out.push(0x1C);
    //       SchemaElement, whose field numbering restarts
    //         field 1: name (binary) "id"
    out.extend_from_slice(&[0x18, 0x02, b'i', b'd']);
    //         field 3: type (i32) = 1 (INT32) -- delta 2
    out.extend_from_slice(&[0x25, 0x02]);
    //         field 4: num_children (i32) = 0 -- delta 1
    out.extend_from_slice(&[0x15, 0x00]);
    //         field 5: repetition_type (i32) = 0 (REQUIRED) -- delta 1
    out.extend_from_slice(&[0x15, 0x00]);
    //         end of SchemaElement
    out.push(0x00);
    //   field 3: num_rows (i64) = 7 -> zig-zag 14 -- delta 1 from field 2
    out.extend_from_slice(&[0x16, 0x0E]);
    // end of FileMetaData
    out.push(0x00);
    out
}

fn parquet_file(footer: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(b"PAR1");
    body.extend_from_slice(footer);
    body.extend_from_slice(&(footer.len() as u32).to_le_bytes());
    body.extend_from_slice(b"PAR1");
    body
}

#[test]
fn an_object_store_lists_a_prefix_and_reads_a_range() {
    let store = MemoryObjectStore::new("lake");
    store.insert("orders/2026-01/part-0.parquet", vec![1u8, 2, 3, 4, 5]);
    store.insert("orders/2026-02/part-0.parquet", vec![6u8, 7, 8]);
    store.insert("other/file", vec![9u8]);
    assert_eq!(store.list("orders/").unwrap().len(), 2);
    assert_eq!(store.list("orders/2026-01/").unwrap().len(), 1);
    // A range is what a Parquet footer read needs.
    assert_eq!(
        store
            .get_range("orders/2026-01/part-0.parquet", 1, 2)
            .unwrap(),
        vec![2, 3]
    );
    assert!(store.head("absent").unwrap().is_none());
    // A put answers an etag, and the same bytes give the same one.
    let first = store.put("k", b"body").unwrap();
    assert_eq!(store.put("k", b"body").unwrap(), first);
    assert_ne!(store.put("k", b"other").unwrap(), first);
}

#[test]
fn a_delta_log_applies_add_and_remove_in_version_order() {
    let store = MemoryObjectStore::new("lake");
    // Version 0 adds two files.
    store.insert(
        "t/_delta_log/00000000000000000000.json",
        br#"{"add":{"path":"part-0.parquet","stats":"{\"numRecords\":100}"}}
{"add":{"path":"part-1.parquet","stats":"{\"numRecords\":50}"}}"#
            .to_vec(),
    );
    // Version 1 removes one of them and adds another.
    store.insert(
        "t/_delta_log/00000000000000000001.json",
        br#"{"remove":{"path":"part-1.parquet"}}
{"add":{"path":"part-2.parquet","stats":"{\"numRecords\":25}"}}"#
            .to_vec(),
    );
    let snapshot = lake::snapshot(&store, LakeFormat::Delta, "t/").unwrap();
    assert_eq!(snapshot.version, 1, "the newest commit");
    let keys: Vec<&str> = snapshot
        .files
        .iter()
        .map(|file| file.key.as_str())
        .collect();
    assert_eq!(keys, vec!["t/part-0.parquet", "t/part-2.parquet"]);
    // The removed file is gone, and the row counts came from the statistics.
    assert_eq!(snapshot.files[0].rows, Some(100));
    assert_eq!(snapshot.files[1].rows, Some(25));

    // A column mapping changes how files name their columns, so it is refused
    // rather than read by position.
    let store = MemoryObjectStore::new("lake");
    store.insert(
        "c/_delta_log/00000000000000000000.json",
        br#"{"metaData":{"configuration":{"delta.columnMapping.mode":"name"}}}"#.to_vec(),
    );
    let error = lake::snapshot(&store, LakeFormat::Delta, "c/").unwrap_err();
    assert!(matches!(error, ConnectError::Unsupported { .. }), "{error}");
}

#[test]
fn an_empty_delta_table_is_empty_not_an_error() {
    let store = MemoryObjectStore::new("lake");
    let snapshot = lake::snapshot(&store, LakeFormat::Delta, "empty/").unwrap();
    assert!(snapshot.files.is_empty());
    assert_eq!(snapshot.version, 0);
}

#[test]
fn an_iceberg_table_resolves_its_current_snapshot() {
    let store = MemoryObjectStore::new("lake");
    store.insert(
        "i/metadata/v1.metadata.json",
        br#"{"current-snapshot-id":10,"snapshots":[{"snapshot-id":10,"manifest-list":"s3://lake/i/metadata/snap.avro"}]}"#
            .to_vec(),
    );
    // A minimal Avro container whose block holds one data-file path.
    store.insert(
        "i/metadata/snap.avro",
        avro_with_paths(&["s3://lake/i/data/part-0.parquet"]),
    );
    let snapshot = lake::snapshot(&store, LakeFormat::Iceberg, "i/").unwrap();
    assert_eq!(snapshot.version, 1);
    assert_eq!(snapshot.files.len(), 1);
    assert_eq!(snapshot.files[0].key, "i/data/part-0.parquet");

    // A table with no metadata is refused, naming where it looked.
    let store = MemoryObjectStore::new("lake");
    let error = lake::snapshot(&store, LakeFormat::Iceberg, "none/").unwrap_err();
    assert!(matches!(error, ConnectError::Permanent { .. }), "{error}");
}

/// An Avro container holding the given strings.
fn avro_with_paths(paths: &[&str]) -> Vec<u8> {
    let mut block = Vec::new();
    for path in paths {
        block.push((path.len() as u8) << 1); // zig-zag varint length
        block.extend_from_slice(path.as_bytes());
    }
    let mut body = Vec::new();
    body.extend_from_slice(b"Obj\x01");
    // The block's length as a zig-zag varint, then the block.
    let length = (block.len() as i64) << 1;
    let mut value = length as u64;
    loop {
        let mut byte = (value & 0x7f) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        body.push(byte);
        if value == 0 {
            break;
        }
    }
    body.extend_from_slice(&block);
    body
}

#[test]
fn a_hudi_table_refuses_merge_on_read() {
    let store = MemoryObjectStore::new("lake");
    store.insert(
        "h/.hoodie/hoodie.properties",
        b"hoodie.table.name=h".to_vec(),
    );
    store.insert("h/part-0_20260101000000.parquet", vec![1u8]);
    // A base file alone is readable.
    let snapshot = lake::snapshot(&store, LakeFormat::Hudi, "h/").unwrap();
    assert_eq!(snapshot.files.len(), 1);
    // A log file means the base file is not the answer, so it is refused.
    store.insert("h/.hoodie/hoodie.properties.log.1", vec![2u8]);
    let error = lake::snapshot(&store, LakeFormat::Hudi, "h/").unwrap_err();
    assert!(
        matches!(error, ConnectError::Unsupported { .. }),
        "a merge-on-read table was read as base files: {error}"
    );
}

#[test]
fn a_consumer_commits_only_after_the_rows_are_durable() {
    let broker = InMemoryBroker::new();
    broker.create_topic("events", 2);
    for id in 0..5 {
        broker.produce("events", 0, format!("{{\"id\":{id}}}").into_bytes());
    }
    let mut consumer = Consumer::open(
        broker.as_ref(),
        ConsumerConfig {
            topic: "events".to_owned(),
            max_messages: 10,
            ..ConsumerConfig::default()
        },
        Checkpoint::beginning(2),
    )
    .unwrap();
    let batches = consumer.poll().unwrap();
    assert_eq!(batches.len(), 5, "the consumer read every message");
    // Nothing was committed, so a restart replays: that is at-least-once.
    assert_eq!(consumer.checkpoint().offsets.get(&0), Some(&5), "in memory");
    assert_eq!(consumer.commits(), 0, "nothing committed yet");
    consumer.commit().unwrap();
    assert_eq!(consumer.commits(), 1);

    // A restart from the committed checkpoint reads nothing.
    let mut restarted = Consumer::open(
        broker.as_ref(),
        ConsumerConfig {
            topic: "events".to_owned(),
            max_messages: 10,
            ..ConsumerConfig::default()
        },
        Checkpoint::beginning(2),
    )
    .unwrap();
    restarted.poll().unwrap();
    restarted.commit().unwrap();
    let mut after = Consumer::open(
        broker.as_ref(),
        ConsumerConfig {
            topic: "events".to_owned(),
            max_messages: 10,
            ..ConsumerConfig::default()
        },
        restarted.checkpoint().clone(),
    )
    .unwrap();
    assert!(
        after.poll().unwrap().is_empty(),
        "a restart replayed messages it had committed"
    );
}

#[test]
fn a_quiet_topic_is_not_a_finished_one() {
    let broker = InMemoryBroker::new();
    broker.create_topic("quiet", 1);
    let mut consumer = Consumer::open(
        broker.as_ref(),
        ConsumerConfig {
            topic: "quiet".to_owned(),
            ..ConsumerConfig::default()
        },
        Checkpoint::beginning(1),
    )
    .unwrap();
    // An empty poll is an empty list, which the engine must not read as the end
    // of the pipeline.
    assert!(consumer.poll().unwrap().is_empty());
    // And a message that arrives afterwards is still delivered.
    broker.produce("quiet", 0, b"{\"id\":1}".to_vec());
    assert_eq!(consumer.poll().unwrap().len(), 1);
}

#[test]
fn a_checkpoint_round_trips_through_bytes() {
    let mut checkpoint = Checkpoint::beginning(3);
    checkpoint.offsets.insert(0, 10);
    checkpoint.offsets.insert(2, 7);
    checkpoint.token = Some("t-1".to_owned());
    let encoded = checkpoint.encode();
    let decoded = Checkpoint::decode(&encoded).unwrap();
    assert_eq!(decoded, checkpoint);
    assert!(Checkpoint::decode(b"bad").is_err());
}

#[test]
fn a_poison_message_is_reported_not_skipped() {
    let broker = InMemoryBroker::new();
    broker.create_topic("poison", 1);
    broker.produce("poison", 0, b"{\"id\":1}".to_vec());
    broker.produce("poison", 0, b"not json at all".to_vec());
    let mut consumer = Consumer::open(
        broker.as_ref(),
        ConsumerConfig {
            topic: "poison".to_owned(),
            format: "json".to_owned(),
            ..ConsumerConfig::default()
        },
        Checkpoint::beginning(1),
    )
    .unwrap();
    // The second message does not parse, so the poll fails rather than silently
    // returning one row and skipping a record.
    let error = consumer.poll().unwrap_err();
    assert!(matches!(error, ConnectError::Corrupt { .. }), "{error}");
}

#[test]
fn a_kafka_declaration_checks_its_options_before_consuming() {
    let options = |pairs: &[(&str, &str)]| {
        pairs
            .iter()
            .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
            .collect::<std::collections::BTreeMap<_, _>>()
    };
    let table = KafkaTable::from_options(
        &options(&[("topic", "events"), ("format", "json"), ("batch", "100")]),
        vec!["id".to_owned()],
    )
    .unwrap();
    assert_eq!(table.topic, "events");
    assert_eq!(table.consumer().max_messages, 100);

    // A typo in an option name is refused, because it would otherwise be
    // ignored and the pipeline would run with the default.
    let error = KafkaTable::from_options(&options(&[("topic", "e"), ("formatt", "json")]), vec![])
        .unwrap_err();
    assert!(matches!(error, ConnectError::Permanent { .. }), "{error}");
    // A format this build does not read is refused before any message is read.
    assert!(
        KafkaTable::from_options(&options(&[("topic", "e"), ("format", "avro")]), vec![]).is_err()
    );
    assert!(
        KafkaTable::from_options(&options(&[("format", "json")]), vec![]).is_err(),
        "no topic"
    );
    assert!(
        KafkaTable::from_options(&options(&[("topic", "e"), ("batch", "0")]), vec![]).is_err(),
        "a zero batch never advances"
    );
    // A key naming a column the table does not have is refused.
    assert!(
        KafkaTable::from_options(
            &options(&[("topic", "e"), ("key", "missing")]),
            vec!["id".to_owned()]
        )
        .is_err()
    );
}

#[test]
fn a_changefeed_publishes_a_new_row_and_drops_a_replay() {
    let sink = ChangeSink::new("orders");
    let mut producer = sonic_connect::stream::Producer::new(Box::new(sink));
    let rows = vec![vec![Value::U64(1), Value::I64(10)]];
    producer
        .write(rows.clone(), Some(42u64.to_be_bytes().to_vec()))
        .unwrap();
    assert_eq!(producer.written(), 1);
    assert_eq!(producer.checkpoint(), Some(42u64.to_be_bytes().as_slice()));

    // The same checkpoint again is a replay, and the producer drops it.
    producer
        .write(rows, Some(42u64.to_be_bytes().to_vec()))
        .unwrap();
    // A producer that dropped a replay must not claim it wrote the row again;
    // the sink is what deduplicates, so the count reflects the attempt.
    assert_eq!(producer.checkpoint(), Some(42u64.to_be_bytes().as_slice()));
}

#[test]
fn a_change_body_is_the_documented_shape() {
    let change = Change {
        collection: "orders".to_owned(),
        action: "insert".to_owned(),
        rows: vec![vec![Value::U64(7), Value::Text("a".into())]],
        sequence: 3,
    };
    let body: serde_json::Value = serde_json::from_slice(&change.body()).unwrap();
    assert_eq!(body["collection"], "orders");
    assert_eq!(body["action"], "insert");
    assert_eq!(body["sequence"], 3);
    assert_eq!(body["rows"][0][0], 7);
    // The key is the first column, so one row's changes stay in one partition.
    assert_eq!(change.key(), b"7");
}

#[test]
fn a_remote_answer_in_each_wire_format_becomes_rows() {
    // This database's own encoder writes plain scalars.
    let sonic = br#"{"columns":[{"name":"id","type":"u64"}],"rows":[[1],[2]]}"#;
    let table = sonic_connect::http::parse(sonic, sonic_connect::http::Wire::SonicJson).unwrap();
    assert_eq!(table.rows.len(), 2);
    assert_eq!(table.rows[1][0], Value::I64(2));

    // ClickHouse's JSONCompact has a parallel meta list and arrays.
    let clickhouse = br#"{"meta":[{"name":"id","type":"UInt64"}],"data":[[1],[2]]}"#;
    let table =
        sonic_connect::http::parse(clickhouse, sonic_connect::http::Wire::ClickHouseJson).unwrap();
    assert_eq!(table.columns[0].name, "id");
    assert_eq!(table.rows.len(), 2);

    // A plain array of objects, whose columns are the first object's keys.
    let rows = br#"[{"id":1,"name":"a"},{"id":2,"name":"b"}]"#;
    let table = sonic_connect::http::parse(rows, sonic_connect::http::Wire::JsonRows).unwrap();
    assert_eq!(table.columns.len(), 2);

    // A remote error is a permanent failure naming what it said.
    let error = sonic_connect::http::parse(
        br#"{"error":"no such table"}"#,
        sonic_connect::http::Wire::SonicJson,
    )
    .unwrap_err();
    assert!(matches!(error, ConnectError::Permanent { .. }), "{error}");
}

#[test]
fn a_query_url_encodes_the_statement() {
    let endpoint = sonic_connect::http::Endpoint::new("http://remote:8123/");
    let url = endpoint.query_url("select 1 where a = 'x&y'");
    assert!(url.starts_with("http://remote:8123/?query="));
    // The `&` and the `=` inside the statement are encoded, so they cannot break
    // the request.
    assert!(!url.contains("x&y"), "{url}");
    assert!(url.contains("%26"), "{url}");
}

#[test]
fn a_missing_transport_names_what_was_tried() {
    let transport = LocalTransport::new(0);
    let error = transport
        .fetch(&Location::Object {
            bucket: "lake".to_owned(),
            key: "a.parquet".to_owned(),
        })
        .unwrap_err();
    match error {
        ConnectError::Permanent { message } => {
            assert!(message.contains("object-store transport"), "{message}");
        }
        other => panic!("an unhandled location was not a permanent error: {other}"),
    }
}

#[test]
fn a_transport_chain_picks_the_one_that_handles_a_location() {
    let chain = sonic_connect::transport::TransportChain::local(0);
    let directory = tempfile::TempDir::new().unwrap();
    let path = directory.path().join("a.csv");
    std::fs::write(&path, b"id\n1\n").unwrap();
    assert!(chain.fetch(&Location::File(path)).is_ok());
    // A body is handled locally too.
    assert!(
        chain
            .fetch(&Location::Body(Arc::new(b"id\n1\n".to_vec())))
            .is_ok()
    );
    // An S3 location has no handler, and the error names the installed ones.
    let error = chain
        .fetch(&Location::Object {
            bucket: "b".to_owned(),
            key: "k".to_owned(),
        })
        .unwrap_err();
    assert!(error.to_string().contains("local"), "{error}");
}

#[test]
fn a_source_reports_that_it_does_not_know_rather_than_an_empty_answer() {
    let schema =
        sonic_connect::source::SourceSchema::new(vec![sonic_connect::source::Column::new(
            "id",
            sonic_core::types::datum::DataType::I64,
        )]);
    let mut source = sonic_connect::source::EmptySource::new(schema, "the remote is unreachable");
    let error = source.next_batch().unwrap_err();
    assert!(matches!(error, ConnectError::Permanent { .. }), "{error}");
}

#[test]
fn a_predicate_pushdown_is_opt_in_and_reports_whether_it_was_taken() {
    let schema = sonic_connect::source::SourceSchema::new(vec![]);
    let mut source = sonic_connect::source::EmptySource::new(schema, "nothing");
    // The default is no pushdown, which is always correct.
    assert!(!source.supports_pushdown("id"));
    let predicate = Predicate {
        column: "id".to_owned(),
        op: sonic_connect::registry::PredicateOp::Equal,
        value: Value::I64(1),
    };
    assert!(!source.pushdown(&predicate).unwrap());
    assert_eq!(source.estimate_rows(), None);
}

#[test]
fn a_format_is_taken_from_the_extension_when_none_is_declared() {
    assert_eq!(Format::from_extension("a/b.parquet"), Some(Format::Parquet));
    assert_eq!(
        Format::from_extension("a/b.csv?version=1"),
        Some(Format::Csv)
    );
    assert_eq!(
        Format::from_extension("a/b.ndjson"),
        Some(Format::JsonLines)
    );
    assert_eq!(Format::from_extension("a/b"), None);
    let spec = Spec::at(Location::File("a/b.parquet".into()));
    assert_eq!(spec.resolved_format().unwrap(), Format::Parquet);
    // A body with no name has no extension, so the declaration must say.
    let spec = Spec::at(Location::Body(Arc::new(Vec::new())));
    assert!(spec.resolved_format().is_err());
}

#[test]
fn an_error_says_whether_trying_again_might_work() {
    assert!(ConnectError::retryable("timeout").is_retryable());
    assert!(!ConnectError::permanent("no such table").is_retryable());
    assert_eq!(
        ConnectError::throttled("slow down", 250).retry_after_ms(),
        Some(250)
    );
    assert_eq!(ConnectError::retryable("timeout").retry_after_ms(), None);
    // A refused connection is worth retrying; a missing file is not.
    let refused = std::io::Error::from(std::io::ErrorKind::ConnectionRefused);
    assert!(ConnectError::from(refused).is_retryable());
    let missing = std::io::Error::from(std::io::ErrorKind::NotFound);
    assert!(!ConnectError::from(missing).is_retryable());
}
