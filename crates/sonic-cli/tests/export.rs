//! End-to-end tests for the bulk export path (`--export` and the `export`
//! module).

use std::io::Read;
use std::path::Path;
use std::process::Command;

use sonic_cli::export::{self, ExportCompression, ExportFormat, ExportOptions};
use sonic_core::config::SonicConfig;
use sonic_core::types::datum::{DataType, Value};
use sonic_query::security::Session;
use sonic_query::{Database, Limits};
use tempfile::TempDir;

fn open_at(directory: &Path) -> Database {
    let mut configuration = SonicConfig::default();
    configuration.storage.data_dir = directory.to_path_buf();
    Database::open(&configuration).unwrap()
}

fn run(database: &Database, source: &str) -> sonic_query::QueryResult {
    database
        .execute_as(&Session::system(), source)
        .unwrap_or_else(|error| panic!("`{source}` failed: {error}"))
}

fn insert(database: &Database, statement: &str, values: &[Value]) {
    database
        .execute_with(statement, values)
        .unwrap_or_else(|error| panic!("`{statement}` failed: {error}"));
}

/// A value of `data_type` read from its canonical text by the engine itself.
fn typed(text: &str, data_type: &DataType) -> Value {
    sonic_query::types::coerce(&Value::String(text.into()), data_type)
        .unwrap_or_else(|error| panic!("`{text}` is not a {data_type}: {error}"))
}

fn export(
    database: &Database,
    source: &str,
    path: &Path,
    options: &ExportOptions,
) -> sonic_core::SonicResult<export::ExportSummary> {
    export::export_query(database, &Session::system(), source, path, options)
}

/// A PostgreSQL-style CSV record: `None` is an unquoted empty field, which is
/// how a NULL travels; `Some("")` is a quoted empty string.
fn parse_csv(text: &str) -> Vec<Vec<Option<String>>> {
    let mut records = Vec::new();
    let mut record: Vec<Option<String>> = Vec::new();
    let mut field = String::new();
    let mut quoted_field = false;
    let mut in_quotes = false;
    let mut at_start = true;
    let mut characters = text.chars().peekable();
    while let Some(character) = characters.next() {
        if in_quotes {
            if character == '"' {
                if characters.peek() == Some(&'"') {
                    characters.next();
                    field.push('"');
                } else {
                    in_quotes = false;
                }
            } else {
                field.push(character);
            }
            continue;
        }
        match character {
            '"' if at_start => {
                in_quotes = true;
                quoted_field = true;
                at_start = false;
            }
            ',' => {
                record.push(finish_field(std::mem::take(&mut field), quoted_field));
                quoted_field = false;
                at_start = true;
            }
            '\n' => {
                record.push(finish_field(std::mem::take(&mut field), quoted_field));
                records.push(std::mem::take(&mut record));
                quoted_field = false;
                at_start = true;
            }
            other => {
                field.push(other);
                at_start = false;
            }
        }
    }
    assert!(
        field.is_empty() && record.is_empty(),
        "the export does not end with a complete record"
    );
    records
}

fn finish_field(field: String, quoted: bool) -> Option<String> {
    if field.is_empty() && !quoted {
        None
    } else {
        Some(field)
    }
}

fn unhexadecimal(text: &str) -> Vec<u8> {
    assert!(text.len().is_multiple_of(2), "`{text}` is not hexadecimal");
    (0..text.len())
        .step_by(2)
        .map(|index| u8::from_str_radix(&text[index..index + 2], 16).unwrap())
        .collect()
}

/// Decode one exported CSV field back into a value of the declared type.
///
/// This is deliberately a separate reader, not the encoder in reverse: it
/// proves that a consumer which knows the declared type can rebuild every
/// value from the text alone.
fn decode_field(field: Option<&str>, data_type: &DataType) -> Value {
    let Some(text) = field else {
        return Value::Null;
    };
    match data_type {
        DataType::Bool => Value::Bool(match text {
            "true" => true,
            "false" => false,
            other => panic!("`{other}` is not a boolean"),
        }),
        DataType::U8 => Value::U8(text.parse().unwrap()),
        DataType::U16 => Value::U16(text.parse().unwrap()),
        DataType::U32 => Value::U32(text.parse().unwrap()),
        DataType::U64 => Value::U64(text.parse().unwrap()),
        DataType::I8 => Value::I8(text.parse().unwrap()),
        DataType::I16 => Value::I16(text.parse().unwrap()),
        DataType::I32 => Value::I32(text.parse().unwrap()),
        DataType::I64 => Value::I64(text.parse().unwrap()),
        DataType::F32 => Value::F32(text.parse().unwrap()),
        DataType::F64 => Value::F64(text.parse().unwrap()),
        DataType::Decimal { scale, .. } => {
            let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
            Value::Decimal {
                mantissa: format!("{whole}{fraction}").parse().unwrap(),
                scale: *scale,
            }
        }
        DataType::String { .. } => Value::String(text.into()),
        DataType::Text => Value::Text(text.into()),
        DataType::Bytes => Value::Bytes(unhexadecimal(text).into()),
        DataType::Json => Value::Json(serde_json::from_str(text).unwrap()),
        // The remaining scalar types are parsed from their canonical text by
        // the engine itself, which is exactly the claim the export makes.
        other => typed(text, other),
    }
}

#[test]
fn csv_export_preserves_order_types_nulls_and_escaping() {
    let directory = TempDir::new().unwrap();
    let database = open_at(&directory.path().join("data"));
    run(
        &database,
        "create collection bulk { id: u64 primary, active: bool, score: f64, \
         price: decimal(10,2), name: string(60), note: text }",
    );
    run(
        &database,
        r#"bulk | insert [
            { id: 1, active: true, score: 1.5, price: 12.34, name: "Ada", note: null },
            { id: 2, active: false, score: -0.25, price: 0.00, name: "", note: "plain" },
            { id: 3, active: true, score: 2, price: 7.5,
              name: "Comma, quote \" and\nnewline", note: "cr\rhere" },
        ]"#,
    );
    let path = directory.path().join("bulk.csv");
    let summary = export(
        &database,
        "bulk | sort id | pick id, active, score, price, name, note",
        &path,
        &ExportOptions::default(),
    )
    .unwrap();
    assert_eq!(summary.rows, 3);
    assert_eq!(summary.format, ExportFormat::Csv);
    assert_eq!(summary.compression, ExportCompression::None);
    assert_eq!(
        summary
            .columns
            .iter()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>(),
        ["id", "active", "score", "price", "name", "note"]
    );
    assert_eq!(summary.bytes, std::fs::metadata(&path).unwrap().len());
    let text = std::fs::read_to_string(&path).unwrap();
    assert_eq!(
        text,
        "id,active,score,price,name,note\n\
         1,true,1.5,12.34,Ada,\n\
         2,false,-0.25,0.00,\"\",plain\n\
         3,true,2,7.50,\"Comma, quote \"\" and\nnewline\",\"cr\rhere\"\n"
    );
    // A headerless export starts with the first row.
    let headless = directory.path().join("bulk-headless.csv");
    export(
        &database,
        "bulk | sort id | pick id, active, score, price, name, note",
        &headless,
        &ExportOptions {
            header: false,
            ..ExportOptions::default()
        },
    )
    .unwrap();
    let text = std::fs::read_to_string(&headless).unwrap();
    assert!(text.starts_with("1,true,1.5,12.34,Ada,"), "{text}");
}

#[test]
fn json_and_ndjson_keep_types_and_column_order() {
    let directory = TempDir::new().unwrap();
    let database = open_at(&directory.path().join("data"));
    run(
        &database,
        "create collection shaped { id: u64 primary, ratio: f64, price: decimal(12,2), \
         doc: json, tags: u64[], created: timestamp, blob: bytes, spare: text }",
    );
    insert(
        &database,
        "shaped | insert { id: $1, ratio: $2, price: $3, doc: $4, tags: $5, created: $6, \
         blob: $7, spare: $8 }",
        &[
            Value::U64(7),
            Value::F64(1.5),
            Value::Decimal {
                mantissa: 4205,
                scale: 2,
            },
            Value::Json(serde_json::json!({ "k": [1, true, null] })),
            Value::Json(serde_json::json!([3, 4])),
            typed("2024-05-06T07:08:09Z", &DataType::Timestamp),
            Value::Bytes(vec![0x00, 0xff, 0x10].into()),
            Value::Null,
        ],
    );
    let array_path = directory.path().join("shaped.json");
    export(
        &database,
        "shaped | pick id, ratio, price, doc, tags, created, blob, spare",
        &array_path,
        &ExportOptions {
            format: ExportFormat::Json,
            ..ExportOptions::default()
        },
    )
    .unwrap();
    let text = std::fs::read_to_string(&array_path).unwrap();
    assert!(text.starts_with("[\n{"), "{text}");
    assert!(text.ends_with("\n]\n"), "{text}");
    // The keys stay in query order and every value keeps its JSON type.
    assert!(
        text.contains(
            r#"{"id":7,"ratio":1.5,"price":42.05,"doc":{"k":[1,true,null]},"tags":[3,4],"created":"2024-05-06T07:08:09Z","blob":"00ff10","spare":null}"#
        ),
        "{text}"
    );

    let lines_path = directory.path().join("shaped.ndjson");
    export(
        &database,
        "shaped | pick id, ratio, price, doc, tags, created, blob, spare",
        &lines_path,
        &ExportOptions {
            format: ExportFormat::Ndjson,
            ..ExportOptions::default()
        },
    )
    .unwrap();
    let lines = std::fs::read_to_string(&lines_path).unwrap();
    assert_eq!(lines.lines().count(), 1, "{lines}");
    let document: serde_json::Value = serde_json::from_str(lines.trim_end()).unwrap();
    assert_eq!(document["tags"], serde_json::json!([3, 4]));
    assert_eq!(document["spare"], serde_json::Value::Null);
    // Both JSON formats describe the same documents.
    let array: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(array[0], document);
}

#[test]
fn a_csv_round_trip_rebuilds_every_scalar_value() {
    let source = TempDir::new().unwrap();
    let destination = TempDir::new().unwrap();
    let definition = "create collection trip { id: u64 primary, flag: bool, ratio: f64, \
                      price: decimal(12,2), name: string(40), body: text, blob: bytes, \
                      created: timestamp, day: date, token: uuid }";
    let selection =
        "trip | sort id | pick id, flag, ratio, price, name, body, blob, created, day, token";
    let values = "trip | insert { id: $1, flag: $2, ratio: $3, price: $4, name: $5, \
                  body: $6, blob: $7, created: $8, day: $9, token: $10 }";
    let database = open_at(&source.path().join("data"));
    run(&database, definition);
    insert(
        &database,
        values,
        &[
            Value::U64(1),
            Value::Bool(true),
            Value::F64(0.5),
            Value::Decimal {
                mantissa: 125,
                scale: 2,
            },
            Value::String("Ada, Lovelace".into()),
            Value::Text("line\nbreak".into()),
            Value::Bytes(vec![0xde, 0xad, 0xbe, 0xef].into()),
            typed("2024-01-02T03:04:05Z", &DataType::Timestamp),
            typed("2024-01-02", &DataType::Date),
            typed("550e8400-e29b-41d4-a716-446655440000", &DataType::Uuid),
        ],
    );
    insert(
        &database,
        values,
        &[
            Value::U64(2),
            Value::Bool(false),
            Value::F64(-2.5),
            Value::Decimal {
                mantissa: 0,
                scale: 2,
            },
            Value::String("".into()),
            Value::Null,
            Value::Bytes(Vec::new().into()),
            Value::Null,
            Value::Null,
            Value::Null,
        ],
    );
    insert(
        &database,
        values,
        &[
            Value::U64(3),
            Value::Bool(true),
            Value::F64(1.0),
            Value::Decimal {
                mantissa: 1230,
                scale: 2,
            },
            Value::String("quote \" here".into()),
            Value::Text("cr\rhere".into()),
            Value::Bytes(vec![0x00].into()),
            typed("1970-01-01T00:00:00Z", &DataType::Timestamp),
            typed("1970-01-01", &DataType::Date),
            typed("550e8400-e29b-41d4-a716-446655440001", &DataType::Uuid),
        ],
    );
    let expected = run(&database, selection).rows;
    let path = source.path().join("trip.csv");
    let summary = export(&database, selection, &path, &ExportOptions::default()).unwrap();

    let columns_path = source.path().join("trip.columns.json");
    export::write_columns(&columns_path, &summary.columns, false).unwrap();
    let described: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&columns_path).unwrap()).unwrap();
    assert_eq!(described["format"], export::COLUMNS_FORMAT);
    assert_eq!(described["columns"][0]["name"], "id");
    assert_eq!(described["columns"][0]["type"], "u64");
    assert_eq!(described["columns"][4]["type"], "string(40)");
    assert_eq!(described["columns"][6]["type"], "bytes");
    assert_eq!(described["columns"][7]["type"], "timestamp");

    let text = std::fs::read_to_string(&path).unwrap();
    let records = parse_csv(&text);
    assert_eq!(records.len(), expected.len() + 1);
    assert_eq!(records[0].len(), summary.columns.len());

    // Rebuild the rows from the text and insert them into a fresh database.
    let restored = open_at(&destination.path().join("data"));
    run(&restored, definition);
    let placeholders = summary
        .columns
        .iter()
        .enumerate()
        .map(|(index, column)| format!("`{}`: ${}", column.name, index + 1))
        .collect::<Vec<_>>()
        .join(", ");
    for record in &records[1..] {
        assert_eq!(record.len(), summary.columns.len());
        let values: Vec<Value> = record
            .iter()
            .zip(&summary.columns)
            .map(|(field, column)| decode_field(field.as_deref(), &column.data_type))
            .collect();
        restored
            .execute_with(&format!("trip | insert {{ {placeholders} }}"), &values)
            .unwrap();
    }
    assert_eq!(run(&restored, selection).rows, expected);
    // The byte column really came back as bytes, not as hexadecimal text.
    let blob = run(&restored, "trip | sort id | pick blob").rows;
    assert_eq!(
        blob[0][0],
        Value::Bytes(vec![0xde, 0xad, 0xbe, 0xef].into())
    );
}

#[test]
fn a_json_round_trip_rebuilds_a_rowset() {
    let source = TempDir::new().unwrap();
    let destination = TempDir::new().unwrap();
    let definition = "create collection documents { id: u64 primary, flag: bool, ratio: f64, \
                      name: string(40), doc: json, tags: u64[], created: timestamp, \
                      token: uuid, spare: text }";
    let selection =
        "documents | sort id | pick id, flag, ratio, name, doc, tags, created, token, spare";
    let statement = "documents | insert { id: $1, flag: $2, ratio: $3, name: $4, doc: $5, \
                     tags: $6, created: $7, token: $8, spare: $9 }";
    let database = open_at(&source.path().join("data"));
    run(&database, definition);
    insert(
        &database,
        statement,
        &[
            Value::U64(1),
            Value::Bool(true),
            Value::F64(0.5),
            Value::String("Ada".into()),
            Value::Json(serde_json::json!({ "a": [1, 2] })),
            Value::Json(serde_json::json!([1, 2, 3])),
            typed("2024-01-02T03:04:05Z", &DataType::Timestamp),
            typed("550e8400-e29b-41d4-a716-446655440000", &DataType::Uuid),
            Value::Null,
        ],
    );
    insert(
        &database,
        statement,
        &[
            Value::U64(2),
            Value::Bool(false),
            Value::F64(-2.5),
            Value::String("".into()),
            Value::Null,
            Value::Json(serde_json::json!([])),
            Value::Null,
            Value::Null,
            Value::Text("kept".into()),
        ],
    );
    let expected = run(&database, selection).rows;
    let path = source.path().join("documents.json");
    export(
        &database,
        selection,
        &path,
        &ExportOptions {
            format: ExportFormat::Json,
            ..ExportOptions::default()
        },
    )
    .unwrap();

    let documents: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    let restored = open_at(&destination.path().join("data"));
    run(&restored, definition);
    restored
        .execute_with("documents | insert $1", &[Value::Json(documents)])
        .unwrap();
    assert_eq!(run(&restored, selection).rows, expected);
}

#[test]
fn an_array_is_refused_by_csv_and_kept_by_json() {
    let directory = TempDir::new().unwrap();
    let database = open_at(&directory.path().join("data"));
    run(
        &database,
        "create collection nested { id: u64 primary, tags: u64[] }",
    );
    insert(
        &database,
        "nested | insert { id: $1, tags: $2 }",
        &[Value::U64(1), Value::Json(serde_json::json!([1, 2]))],
    );
    let path = directory.path().join("nested.csv");
    let error = export(
        &database,
        "nested | pick id, tags",
        &path,
        &ExportOptions::default(),
    )
    .unwrap_err();
    assert!(
        error.to_string().contains("export it as json"),
        "unexpected error: {error}"
    );
    assert!(!path.exists(), "a refused export leaves no file");
    assert!(
        std::fs::read_dir(directory.path().join("data"))
            .unwrap()
            .filter_map(Result::ok)
            .all(|entry| !entry.file_name().to_string_lossy().contains("sonic-export")),
        "a refused export leaves no temporary file"
    );

    let json = directory.path().join("nested.json");
    export(
        &database,
        "nested | pick id, tags",
        &json,
        &ExportOptions {
            format: ExportFormat::Json,
            ..ExportOptions::default()
        },
    )
    .unwrap();
    let text = std::fs::read_to_string(&json).unwrap();
    assert!(text.contains(r#"{"id":1,"tags":[1,2]}"#), "{text}");
}

#[test]
fn an_existing_target_is_refused_unless_overwrite_is_given() {
    let directory = TempDir::new().unwrap();
    let database = open_at(&directory.path().join("data"));
    run(&database, "create collection target { id: u64 primary }");
    run(&database, "target | insert { id: 1 }");
    let path = directory.path().join("target.csv");
    std::fs::write(&path, "previous contents\n").unwrap();
    let error = export(
        &database,
        "target | pick id",
        &path,
        &ExportOptions::default(),
    )
    .unwrap_err();
    assert!(error.to_string().contains("already exists"), "{error}");
    assert_eq!(
        std::fs::read_to_string(&path).unwrap(),
        "previous contents\n"
    );
    export(
        &database,
        "target | pick id",
        &path,
        &ExportOptions {
            overwrite: true,
            ..ExportOptions::default()
        },
    )
    .unwrap();
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "id\n1\n");
    // A directory is refused even when replacement was allowed.
    let error = export(
        &database,
        "target | pick id",
        &directory.path().join("data"),
        &ExportOptions {
            overwrite: true,
            ..ExportOptions::default()
        },
    )
    .unwrap_err();
    assert!(error.to_string().contains("directory"), "{error}");
}

#[cfg(unix)]
#[test]
fn a_symbolic_link_target_is_refused() {
    let directory = TempDir::new().unwrap();
    let database = open_at(&directory.path().join("data"));
    run(&database, "create collection linked { id: u64 primary }");
    let real = directory.path().join("real.csv");
    std::fs::write(&real, "keep me\n").unwrap();
    let link = directory.path().join("link.csv");
    std::os::unix::fs::symlink(&real, &link).unwrap();
    let error = export(
        &database,
        "linked | pick id",
        &link,
        &ExportOptions {
            overwrite: true,
            ..ExportOptions::default()
        },
    )
    .unwrap_err();
    assert!(error.to_string().contains("symbolic link"), "{error}");
    assert_eq!(std::fs::read_to_string(&real).unwrap(), "keep me\n");
}

#[test]
fn a_missing_directory_and_an_empty_target_are_refused() {
    let directory = TempDir::new().unwrap();
    let database = open_at(&directory.path().join("data"));
    run(&database, "create collection nowhere { id: u64 primary }");
    let error = export(
        &database,
        "nowhere | pick id",
        &directory.path().join("absent").join("rows.csv"),
        &ExportOptions::default(),
    )
    .unwrap_err();
    assert!(error.to_string().contains("cannot be read"), "{error}");
    let error = export(
        &database,
        "nowhere | pick id",
        Path::new(""),
        &ExportOptions::default(),
    )
    .unwrap_err();
    assert!(error.to_string().contains("empty"), "{error}");
}

#[test]
fn a_large_export_streams_within_a_small_memory_budget() {
    let directory = TempDir::new().unwrap();
    let mut configuration = SonicConfig::default();
    configuration.storage.data_dir = directory.path().join("data");
    let database = Database::open_with(
        &configuration,
        Limits {
            // Far less than the rows hold: only a streaming reader can export
            // them, because a materialized result would exceed the budget.
            max_query_memory: 8 * 1024,
            ..Limits::default()
        },
    )
    .unwrap();
    run(
        &database,
        "create collection streamed { id: u64 primary, body: string(200) }",
    );
    for id in 0..250u64 {
        run(
            &database,
            &format!(
                "streamed | insert {{ id: {id}, body: \"{}\" }}",
                "x".repeat(100)
            ),
        );
    }
    let path = directory.path().join("streamed.ndjson");
    let summary = export(
        &database,
        "streamed | sort id | pick id, body",
        &path,
        &ExportOptions {
            format: ExportFormat::Ndjson,
            ..ExportOptions::default()
        },
    )
    .unwrap();
    assert_eq!(summary.rows, 250);
    let lines = std::fs::read_to_string(&path).unwrap();
    assert_eq!(lines.lines().count(), 250);
}

fn cli(directory: &TempDir, arguments: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_sonic-cli"))
        .args(["--embedded", "--data", directory.path().to_str().unwrap()])
        .args(arguments)
        .output()
        .unwrap()
}

#[test]
fn the_cli_exports_csv_json_ndjson_and_gzip() {
    let directory = TempDir::new().unwrap();
    let created = cli(
        &directory,
        &[
            "--query",
            "create collection items { id: u64 primary, name: string(40) }",
        ],
    );
    assert!(
        created.status.success(),
        "{}",
        String::from_utf8_lossy(&created.stderr)
    );
    let inserted = cli(
        &directory,
        &[
            "--query",
            "items | insert [{ id: 1, name: \"Ada\" }, { id: 2, name: \"Grace\" }]",
        ],
    );
    assert!(
        inserted.status.success(),
        "{}",
        String::from_utf8_lossy(&inserted.stderr)
    );

    let csv = directory.path().join("items.csv");
    let output = cli(
        &directory,
        &[
            "--query",
            "items | sort id | pick id, name",
            "--export",
            csv.to_str().unwrap(),
        ],
    );
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("exported 2 rows in 2 columns"), "{stdout}");
    assert!(stdout.contains("(csv,"), "{stdout}");
    assert_eq!(
        std::fs::read_to_string(&csv).unwrap(),
        "id,name\n1,Ada\n2,Grace\n"
    );

    // A `.json` target selects the JSON array.
    let json = directory.path().join("items.json");
    let output = cli(
        &directory,
        &[
            "--query",
            "items | sort id | pick id, name",
            "--export",
            json.to_str().unwrap(),
        ],
    );
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let documents: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&json).unwrap()).unwrap();
    assert_eq!(
        documents,
        serde_json::json!([{ "id": 1, "name": "Ada" }, { "id": 2, "name": "Grace" }])
    );

    // A `.ndjson.gz` target selects NDJSON and compresses it.
    let archive = directory.path().join("items.ndjson.gz");
    let columns = directory.path().join("items.columns.json");
    let output = cli(
        &directory,
        &[
            "--query",
            "items | sort id | pick id, name",
            "--export",
            archive.to_str().unwrap(),
            "--export-columns",
            columns.to_str().unwrap(),
        ],
    );
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("gzip"), "{stdout}");
    let mut decoded = String::new();
    flate2::read::GzDecoder::new(std::fs::File::open(&archive).unwrap())
        .read_to_string(&mut decoded)
        .unwrap();
    let documents: Vec<serde_json::Value> = decoded
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(documents.len(), 2);
    assert_eq!(documents[0]["name"], "Ada");
    let described: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&columns).unwrap()).unwrap();
    assert_eq!(described["columns"][1]["type"], "string(40)");

    // An explicit format and compression override the file name.
    let named = directory.path().join("items.data");
    let output = cli(
        &directory,
        &[
            "--query",
            "items | sort id | pick id, name",
            "--export",
            named.to_str().unwrap(),
            "--export-format",
            "json",
            "--export-compress",
            "gzip",
        ],
    );
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let mut decoded = String::new();
    flate2::read::GzDecoder::new(std::fs::File::open(&named).unwrap())
        .read_to_string(&mut decoded)
        .unwrap();
    assert!(decoded.contains("\"name\":\"Ada\""), "{decoded}");
}

#[test]
fn the_cli_refuses_an_export_without_embedded_mode() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("rows.csv");
    let output = Command::new(env!("CARGO_BIN_EXE_sonic-cli"))
        .args([
            "--token",
            "secret",
            "--query",
            "items | pick id",
            "--export",
            path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("--embedded"), "{stderr}");
    assert!(!path.exists());
}

#[test]
fn the_cli_refuses_a_write_as_an_export_source() {
    let directory = TempDir::new().unwrap();
    let path = directory.path().join("rows.csv");
    let output = cli(
        &directory,
        &[
            "--query",
            "create collection refused { id: u64 primary }",
            "--export",
            path.to_str().unwrap(),
        ],
    );
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("read-only query"), "{stderr}");
    assert!(!path.exists());
}

#[test]
fn an_empty_export_still_writes_its_header() {
    let directory = TempDir::new().unwrap();
    let database = open_at(&directory.path().join("data"));
    run(&database, "create collection summary { id: u64 primary }");
    let path = directory.path().join("summary.csv");
    let summary = export(
        &database,
        "summary | pick id",
        &path,
        &ExportOptions::default(),
    )
    .unwrap();
    assert_eq!(summary.rows, 0);
    assert_eq!(
        std::fs::read_to_string(&path).unwrap(),
        "id\n",
        "an empty export still writes the header"
    );
    let described = summary.describe(&path);
    assert!(
        described.starts_with("exported 0 rows in 1 columns"),
        "{described}"
    );
    assert!(described.contains("summary.csv"), "{described}");
}
