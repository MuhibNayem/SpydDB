//! Headless integration tests for SpydStudio backend, formatting, highlighting,
//! plan parsing, DDL builder, and profile persistence.

use std::sync::Arc;
use std::time::{Duration, Instant};

use spyd_core::types::datum::Value;
use spyd_studio::backend::{BackendCommand, BackendEvent, BackendHandle, ExplainMode};
use spyd_studio::format::{
    ExportKind, ParamType, QueryParam, export_results, format_cell_compact, format_cell_pretty,
    format_decimal,
};
use spyd_studio::highlight::{check_syntax, highlight_spydql};
use spyd_studio::plan_viz::{OperatorKind, parse_plan_lines};
use spyd_studio::profile::{ConnectionProfile, ProfileStore};
use spyd_studio::snippets::{CollectionDraft, FieldDraft};
use spyd_studio::theme::Palette;
use spyd_wire::Column;
use tempfile::tempdir;

fn wait_for_event<F>(backend: &BackendHandle, mut pred: F) -> BackendEvent
where
    F: FnMut(&BackendEvent) -> bool,
{
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut seen = Vec::new();
    while Instant::now() < deadline {
        for evt in backend.drain_events() {
            if pred(&evt) {
                return evt;
            }
            seen.push(format!("{evt:?}"));
        }
        std::thread::sleep(Duration::from_millis(15));
    }
    panic!("timed out waiting for expected backend event; saw: {seen:#?}");
}

#[test]
fn embedded_connect_seed_query_explain_checkpoint_and_backup() {
    let dir = tempdir().expect("tempdir");
    let data_dir = dir.path().join("store");
    let backup_dir = dir.path().join("backup");

    let backend = BackendHandle::spawn(None);
    let profile = ConnectionProfile::new_embedded("Test Store", data_dir);

    backend.send(BackendCommand::Connect(profile));
    let connected = wait_for_event(&backend, |e| matches!(e, BackendEvent::Connected { .. }));
    assert!(matches!(
        connected,
        BackendEvent::Connected {
            is_embedded: true,
            ..
        }
    ));

    // Seed multi-model demo collections
    backend.send(BackendCommand::SeedDemoData);
    let seeded = wait_for_event(&backend, |e| matches!(e, BackendEvent::OperationOk(_)));
    assert!(matches!(seeded, BackendEvent::OperationOk(_)));

    // Verify schema introspection picks up seeded collections and fields
    backend.send(BackendCommand::RefreshSchema);
    let schema_evt = wait_for_event(&backend, |e| matches!(e, BackendEvent::SchemaUpdated(_)));
    if let BackendEvent::SchemaUpdated(schema) = schema_evt {
        let names: Vec<&str> = schema.collections.iter().map(|c| c.name.as_str()).collect();
        assert!(names.contains(&"customers"));
        assert!(names.contains(&"telemetry_events"));
        assert!(names.contains(&"articles"));
        assert!(names.contains(&"datacenters"));
        let telemetry = schema
            .collections
            .iter()
            .find(|c| c.name == "telemetry_events")
            .expect("telemetry_events");
        assert!(telemetry.is_columnar);
    }

    // Parameterized query execution
    backend.send(BackendCommand::ExecuteQuery {
        tab_id: 1,
        sql: "customers | where tier == $1 | sort id".to_owned(),
        parameters: vec![Value::Text(Arc::from("enterprise"))],
        explain_mode: ExplainMode::None,
    });
    let q_evt = wait_for_event(&backend, |e| matches!(e, BackendEvent::QueryResult(_)));
    if let BackendEvent::QueryResult(res) = q_evt {
        assert_eq!(res.rows.len(), 3);
    }

    // Explain Analyze execution
    backend.send(BackendCommand::ExecuteQuery {
        tab_id: 2,
        sql: "customers | where tier == \"enterprise\" | count".to_owned(),
        parameters: vec![],
        explain_mode: ExplainMode::ExplainAnalyze,
    });
    let exp_evt = wait_for_event(&backend, |e| matches!(e, BackendEvent::QueryResult(_)));
    if let BackendEvent::QueryResult(res) = exp_evt {
        assert!(!res.rows.is_empty());
        let lines: Vec<String> = res
            .rows
            .iter()
            .filter_map(|r| r.first())
            .map(|v| format_cell_compact(v, 256))
            .collect();
        let nodes = parse_plan_lines(&lines);
        assert!(!nodes.is_empty());
    }

    // Checkpoint and live backup
    backend.send(BackendCommand::Checkpoint);
    let cp_evt = wait_for_event(&backend, |e| matches!(e, BackendEvent::OperationOk(_)));
    assert!(matches!(cp_evt, BackendEvent::OperationOk(_)));

    backend.send(BackendCommand::BackupTo(backup_dir.clone()));
    let bk_evt = wait_for_event(&backend, |e| matches!(e, BackendEvent::OperationOk(_)));
    assert!(matches!(bk_evt, BackendEvent::OperationOk(_)));
    assert!(backup_dir.exists());

    // Telemetry refresh
    backend.send(BackendCommand::RefreshTelemetry);
    let tel_evt = wait_for_event(&backend, |e| matches!(e, BackendEvent::TelemetryUpdated(_)));
    if let BackendEvent::TelemetryUpdated(tel) = tel_evt {
        assert!(!tel.all_metrics.is_empty());
        assert!(!tel.collations.rows.is_empty());
    }
}

#[test]
fn syntax_highlighter_and_live_diagnostics_use_real_spydql_compiler() {
    let valid = "customers | where id == $1 | sort name | take 10";
    let diag = check_syntax(valid).expect("diagnostic");
    assert!(diag.is_ok);

    let job = highlight_spydql(valid, &Palette::DARK, 600.0);
    assert!(!job.sections.is_empty());

    let invalid = "customers | where ===";
    let bad = check_syntax(invalid).expect("diagnostic");
    assert!(!bad.is_ok);
}

#[test]
fn value_formatting_params_and_exports_work_cleanly() {
    assert_eq!(format_decimal(12345, 2), "123.45");
    assert_eq!(format_decimal(-5, 2), "-0.05");

    let vec_val = Value::Vector(Arc::from(vec![0.5_f32, 0.5, 0.5, 0.5]));
    assert!(format_cell_pretty(&vec_val).contains("L2 Norm:    1.000000"));

    let p = QueryParam {
        kind: ParamType::GeoPoint,
        raw: "51.5074, -0.1278".to_owned(),
    };
    assert_eq!(
        p.to_value().unwrap(),
        Value::GeoPoint {
            lat: 51.5074,
            lng: -0.1278
        }
    );

    let cols = vec![
        Column {
            name: "id".to_owned(),
            data_type: "U64".to_owned(),
        },
        Column {
            name: "name".to_owned(),
            data_type: "Text".to_owned(),
        },
    ];
    let rows = vec![vec![Value::U64(1), Value::Text(Arc::from("Ada, Lovelace"))]];

    let mut csv_buf = Vec::new();
    export_results(&mut csv_buf, &cols, &rows, ExportKind::Csv).unwrap();
    let csv = String::from_utf8(csv_buf).unwrap();
    assert!(csv.contains("\"Ada, Lovelace\""));

    let mut json_buf = Vec::new();
    export_results(&mut json_buf, &cols, &rows, ExportKind::Json).unwrap();
    let json = String::from_utf8(json_buf).unwrap();
    assert!(json.contains("\"name\": \"Ada, Lovelace\""));
}

#[test]
fn collection_wizard_ddl_parses_as_valid_spydql() {
    let draft = CollectionDraft {
        schema: "public".to_owned(),
        name: "sensors".to_owned(),
        columnar: true,
        schemaless: false,
        fields: vec![
            FieldDraft {
                name: "id".to_owned(),
                data_type: "u64".to_owned(),
                primary: true,
                not_null: true,
                auto_increment: true,
                encrypted: false,
            },
            FieldDraft {
                name: "reading".to_owned(),
                data_type: "f64".to_owned(),
                primary: false,
                not_null: true,
                auto_increment: false,
                encrypted: false,
            },
        ],
    };
    let ddl = draft.to_ddl().unwrap();
    let diag = check_syntax(&ddl).unwrap();
    assert!(
        diag.is_ok,
        "generated DDL failed to parse: {ddl}\n{}",
        diag.message
    );
}

#[test]
fn profile_store_round_trips_and_validates() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("profiles.json");
    let store = ProfileStore::default();
    store.save_to(&path).unwrap();
    let loaded = ProfileStore::load_from(&path);
    assert_eq!(loaded.profiles.len(), store.profiles.len());

    let mut bad = ConnectionProfile::new_spydwire("Bad", "127.0.0.1", 0);
    assert!(bad.validate().is_err());
    bad.name.clear();
    assert!(bad.validate().is_err());
}

#[test]
fn plan_parser_classifies_operators() {
    let lines = vec![
        "project (id, name)".to_owned(),
        "  index scan on customers.idx_tier".to_owned(),
        "    estimate: costed keeps 3 of 100 rows".to_owned(),
    ];
    let nodes = parse_plan_lines(&lines);
    assert_eq!(nodes.len(), 3);
    assert_eq!(nodes[0].kind, OperatorKind::Project);
    assert_eq!(nodes[1].kind, OperatorKind::IndexScan);
    assert_eq!(nodes[1].depth, 1);
    assert_eq!(nodes[2].kind, OperatorKind::Estimate);
    assert_eq!(nodes[2].depth, 2);
}
