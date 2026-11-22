//! Lake tables: a snapshot's files read as one set of rows.

mod support;

use sonic_connect::lake::{self, LakeFormat};
use sonic_connect::registry::Spec;
use sonic_connect::store::MemoryObjectStore;
use sonic_connect::transport::Location;
use sonic_core::types::datum::Value;

use support::parquet_writer::write_parquet;

fn spec() -> Spec {
    Spec::at(Location::Body(std::sync::Arc::new(Vec::new())))
}

#[test]
fn a_parquet_file_reads_its_pages() {
    // The reader is checked against a file the test writes from the format's
    // own rules, so an encoder and decoder that agree on the same mistake would
    // still be caught by the values a person can read.
    let body = write_parquet(&[1, 2, 3], &["alpha", "beta", "gamma"]);
    let footer = sonic_connect::parquet::footer(&body).unwrap();
    assert_eq!(footer.rows, 3);
    assert_eq!(footer.schema.columns.len(), 2);
    assert_eq!(footer.schema.columns[0].name, "id");
    assert_eq!(footer.schema.columns[1].name, "name");
    assert_eq!(footer.row_groups.len(), 1);
    assert_eq!(footer.row_groups[0].chunks.len(), 2);

    let rows = sonic_connect::parquet::read(&body).unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0][0], Value::I64(1));
    assert_eq!(rows[0][1], Value::Text("alpha".into()));
    assert_eq!(rows[2][0], Value::I64(3));
    assert_eq!(rows[2][1], Value::Text("gamma".into()));
}

#[test]
fn a_delta_table_reads_every_file_its_snapshot_names() {
    let store = MemoryObjectStore::new("lake");
    // Two data files, one added in each of two commits.
    store.insert("t/part-0.parquet", write_parquet(&[1, 2], &["a", "b"]));
    store.insert("t/part-1.parquet", write_parquet(&[3], &["c"]));
    // Commit 0 adds the first, commit 1 adds the second.
    store.insert(
        "t/_delta_log/00000000000000000000.json",
        br#"{"add":{"path":"part-0.parquet","stats":"{\"numRecords\":2}"}}"#.to_vec(),
    );
    store.insert(
        "t/_delta_log/00000000000000000001.json",
        br#"{"add":{"path":"part-1.parquet","stats":"{\"numRecords\":1}"}}"#.to_vec(),
    );

    let table = lake::read(&store, LakeFormat::Delta, "t/", &spec()).unwrap();
    assert_eq!(table.version, 1, "the newest commit");
    assert_eq!(table.schema.columns.len(), 2);
    // Both files were read, which is what a snapshot means.
    assert_eq!(table.rows.len(), 3);
    assert_eq!(table.rows[0][0], Value::I64(1));
    assert_eq!(table.rows[2][0], Value::I64(3));
    assert_eq!(table.rows[2][1], Value::Text("c".into()));
}

#[test]
fn a_lake_read_applies_a_removal_from_the_log() {
    let store = MemoryObjectStore::new("lake");
    store.insert("t/part-0.parquet", write_parquet(&[1], &["kept"]));
    store.insert("t/part-1.parquet", write_parquet(&[2], &["removed"]));
    store.insert(
        "t/_delta_log/00000000000000000000.json",
        br#"{"add":{"path":"part-0.parquet"}}
{"add":{"path":"part-1.parquet"}}"#
            .to_vec(),
    );
    // A later commit removes the second file.
    store.insert(
        "t/_delta_log/00000000000000000001.json",
        br#"{"remove":{"path":"part-1.parquet"}}"#.to_vec(),
    );
    let table = lake::read(&store, LakeFormat::Delta, "t/", &spec()).unwrap();
    // The removed file's row must not appear: reading it would answer a row
    // the log has deleted.
    assert_eq!(table.rows.len(), 1);
    assert_eq!(table.rows[0][1], Value::Text("kept".into()));
}

#[test]
fn a_lake_file_of_a_format_this_build_cannot_read_is_refused_by_name() {
    let store = MemoryObjectStore::new("lake");
    store.insert("t/part-0.orc", vec![1u8, 2, 3]);
    store.insert(
        "t/_delta_log/00000000000000000000.json",
        br#"{"add":{"path":"part-0.orc"}}"#.to_vec(),
    );
    let error = lake::read(&store, LakeFormat::Delta, "t/", &spec()).unwrap_err();
    let text = error.to_string();
    assert!(
        text.contains("orc") || text.contains("format"),
        "an unreadable file was not named: {text}"
    );
}
