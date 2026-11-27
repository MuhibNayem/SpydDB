//! End-to-end integration tests for Phase 1: native OTLP/HTTP (JSON, Protobuf,
//! gzip) & OTLP/gRPC intake, tail-based sampling, service dependency edges, error
//! grouping, profiling flame graphs, RUM Web Vitals, and HTTP/TCP synthetics.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use flate2::Compression;
use flate2::write::GzEncoder;
use prost::Message as _;
use serde_json::{Value as JsonValue, json};
use spyd_core::config::{NetworkConfig, SpydConfig};
use spyd_query::Database;
use spyd_server::otlp_ingest::decompress_gzip_bounded;
use spyd_server::otlp_ingest::proto::collector::logs::v1::ExportLogsServiceRequest;
use spyd_server::otlp_ingest::proto::collector::logs::v1::logs_service_client::LogsServiceClient;
use spyd_server::otlp_ingest::proto::collector::metrics::v1::ExportMetricsServiceRequest;
use spyd_server::otlp_ingest::proto::collector::metrics::v1::metrics_service_client::MetricsServiceClient;
use spyd_server::otlp_ingest::proto::collector::trace::v1::ExportTraceServiceRequest;
use spyd_server::otlp_ingest::proto::collector::trace::v1::trace_service_client::TraceServiceClient;
use spyd_server::otlp_ingest::proto::common::v1::{AnyValue, KeyValue, any_value::Value as AnyVal};
use spyd_server::otlp_ingest::proto::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use spyd_server::otlp_ingest::proto::metrics::v1::{
    Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, metric::Data as MetricData,
    number_data_point::Value as NumberVal,
};
use spyd_server::otlp_ingest::proto::resource::v1::Resource;
use spyd_server::otlp_ingest::proto::trace::v1::{
    ResourceSpans, ScopeSpans, Span, Status, span::Event,
};
use spyd_server::{ClientIdentity, Server, ServerConfig, ServerHandle};
use tempfile::TempDir;
use tokio::runtime::Runtime;
use tonic::metadata::MetadataValue;
use tonic::transport::Channel;
use tonic::{Code, Request};

fn engine(dir: &Path) -> SpydConfig {
    let mut cfg = SpydConfig::default();
    cfg.storage.data_dir = dir.join("store");
    cfg.network = NetworkConfig {
        bind_address: "127.0.0.1".to_owned(),
        port: 0,
        max_connections: 32,
        ..NetworkConfig::default()
    };
    cfg
}

fn start_server(dir: &Path) -> ServerHandle {
    let db = Database::open(&engine(dir)).unwrap();
    db.execute("create role admin { grant all on database(*) grant all on system(*) }")
        .unwrap();
    let cfg = ServerConfig {
        http_bind: Some("127.0.0.1:0".to_owned()),
        grpc_bind: Some("127.0.0.1:0".to_owned()),
        tokens: vec![ClientIdentity {
            token: "admin-tok".to_owned(),
            user: "admin".to_owned(),
            roles: vec!["admin".to_owned()],
            tenant: None,
            attributes: Default::default(),
        }],
        ..ServerConfig::default()
    };
    Server::start(Arc::new(db), engine(dir), cfg).unwrap()
}

struct HttpResp {
    status: u16,
    body: Vec<u8>,
}

impl HttpResp {
    fn json(&self) -> JsonValue {
        serde_json::from_slice(&self.body).unwrap_or_else(|e| {
            panic!(
                "response status={} is not JSON ({e}): {}",
                self.status,
                String::from_utf8_lossy(&self.body)
            )
        })
    }
}

fn http_req(
    addr: SocketAddr,
    method: &str,
    path: &str,
    token: Option<&str>,
    content_type: Option<&str>,
    extra_headers: &[(&str, &str)],
    body: &[u8],
) -> HttpResp {
    let mut stream = TcpStream::connect(addr).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let mut head = format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n");
    if let Some(tok) = token {
        head.push_str(&format!("Authorization: Bearer {tok}\r\n"));
    }
    if let Some(ct) = content_type {
        head.push_str(&format!("Content-Type: {ct}\r\n"));
    }
    for (k, v) in extra_headers {
        head.push_str(&format!("{k}: {v}\r\n"));
    }
    if !matches!(method, "GET" | "HEAD" | "DELETE" | "OPTIONS") {
        head.push_str(&format!("Content-Length: {}\r\n", body.len()));
    }
    head.push_str("\r\n");
    stream.write_all(head.as_bytes()).unwrap();
    if !body.is_empty() && !matches!(method, "GET" | "HEAD" | "DELETE" | "OPTIONS") {
        stream.write_all(body).unwrap();
    }
    stream.flush().unwrap();

    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap();
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .expect("HTTP header separator");
    let header_txt = std::str::from_utf8(&raw[..split]).unwrap();
    let status = header_txt
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse::<u16>()
        .unwrap();
    HttpResp {
        status,
        body: raw[split + 4..].to_vec(),
    }
}

fn kv_str(k: &str, v: &str) -> KeyValue {
    KeyValue {
        key: k.to_owned(),
        value: Some(AnyValue {
            value: Some(AnyVal::StringValue(v.to_owned())),
        }),
    }
}

#[test]
fn otlp_http_json_protobuf_gzip_and_guards() {
    let dir = TempDir::new().unwrap();
    let server = start_server(dir.path());
    let addr = server.http_address().unwrap();

    // 1. Unauthenticated rejected with 401
    let unauth = http_req(
        addr,
        "POST",
        "/v1/traces",
        None,
        Some("application/json"),
        &[],
        b"{}",
    );
    assert_eq!(unauth.status, 401);

    // 2. Unsupported Content-Type rejected with 415
    let bad_ct = http_req(
        addr,
        "POST",
        "/v1/traces",
        Some("admin-tok"),
        Some("text/plain"),
        &[],
        b"hi",
    );
    assert_eq!(bad_ct.status, 415);

    // 3. Zip-bomb bounded decompression guard
    let mut enc = GzEncoder::new(Vec::new(), Compression::default());
    enc.write_all(&vec![b'a'; 4096]).unwrap();
    let gz = enc.finish().unwrap();
    let bomb = decompress_gzip_bounded(&gz, 1024);
    assert_eq!(bomb.unwrap_err().0, 413);

    // 4. OTLP/HTTP JSON trace + automatic service edge + error grouping
    let trace_id = "0102030405060708090a0b0c0d0e0f10";
    let root_span_id = "1111111111111111";
    let child_span_id = "2222222222222222";
    let json_traces = json!({
        "resourceSpans": [
            {
                "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "api-gateway" } }] },
                "scopeSpans": [{
                    "scope": { "name": "http" },
                    "spans": [{
                        "traceId": trace_id,
                        "spanId": root_span_id,
                        "name": "POST /checkout",
                        "kind": 2,
                        "startTimeUnixNano": "1700000000000000000",
                        "endTimeUnixNano":   "1700000000150000000",
                        "status": { "code": 2, "message": "checkout failed" }
                    }]
                }]
            },
            {
                "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "checkout-svc" } }] },
                "scopeSpans": [{
                    "scope": { "name": "rpc" },
                    "spans": [{
                        "traceId": trace_id,
                        "spanId": child_span_id,
                        "parentSpanId": root_span_id,
                        "name": "SELECT orders",
                        "kind": 3,
                        "startTimeUnixNano": "1700000000010000000",
                        "endTimeUnixNano":   "1700000000120000000",
                        "attributes": [{ "key": "db.system", "value": { "stringValue": "postgresql" } }],
                        "events": [{
                            "name": "exception",
                            "timeUnixNano": "1700000000110000000",
                            "attributes": [
                                { "key": "exception.type", "value": { "stringValue": "TimeoutError" } },
                                { "key": "exception.message", "value": { "stringValue": "db connection 0x7fff12ab timed out at line 42" } },
                                { "key": "exception.stacktrace", "value": { "stringValue": "at checkout.rs:42\nat pool.rs:19" } }
                            ]
                        }],
                        "status": { "code": 2, "message": "timeout" }
                    }]
                }]
            }
        ]
    });
    let resp = http_req(
        addr,
        "POST",
        "/v1/traces",
        Some("admin-tok"),
        Some("application/json"),
        &[],
        serde_json::to_vec(&json_traces).unwrap().as_slice(),
    );
    assert_eq!(resp.status, 200, "{}", String::from_utf8_lossy(&resp.body));
    let j = resp.json();
    assert_eq!(j["accepted"], 2);
    assert!(j["edges_updated"].as_u64().unwrap() >= 2);
    assert!(j["errors_grouped"].as_u64().unwrap() >= 1);

    // 5. OTLP/HTTP Gzip Protobuf metrics & logs
    let pb_metrics = ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: Some(Resource {
                attributes: vec![kv_str("service.name", "checkout-svc")],
                dropped_attributes_count: 0,
                entity_refs: Vec::new(),
            }),
            scope_metrics: vec![ScopeMetrics {
                scope: None,
                metrics: vec![Metric {
                    name: "http.server.duration".to_owned(),
                    description: "request duration".to_owned(),
                    unit: "ms".to_owned(),
                    data: Some(MetricData::Gauge(Gauge {
                        data_points: vec![NumberDataPoint {
                            attributes: vec![kv_str("route", "/checkout")],
                            start_time_unix_nano: 1_700_000_000_000_000_000,
                            time_unix_nano: 1_700_000_000_100_000_000,
                            value: Some(NumberVal::AsDouble(123.5)),
                            exemplars: Vec::new(),
                            flags: 0,
                        }],
                    })),
                    metadata: Vec::new(),
                }],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    };
    let mut gz_metrics = GzEncoder::new(Vec::new(), Compression::default());
    gz_metrics.write_all(&pb_metrics.encode_to_vec()).unwrap();
    let m_resp = http_req(
        addr,
        "POST",
        "/v1/metrics",
        Some("admin-tok"),
        Some("application/x-protobuf"),
        &[("Content-Encoding", "gzip")],
        &gz_metrics.finish().unwrap(),
    );
    assert_eq!(m_resp.status, 200);
    assert_eq!(m_resp.json()["accepted"], 1);

    let tid_bytes = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16].to_vec();
    let sid_bytes = [0x22; 8].to_vec();
    let pb_logs = ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: Some(Resource {
                attributes: vec![kv_str("service.name", "checkout-svc")],
                dropped_attributes_count: 0,
                entity_refs: Vec::new(),
            }),
            scope_logs: vec![ScopeLogs {
                scope: None,
                log_records: vec![LogRecord {
                    time_unix_nano: 1_700_000_000_115_000_000,
                    observed_time_unix_nano: 1_700_000_000_115_000_000,
                    severity_number: 17,
                    severity_text: "ERROR".to_owned(),
                    body: Some(AnyValue {
                        value: Some(AnyVal::StringValue(
                            "checkout connection failed trace correlated".to_owned(),
                        )),
                    }),
                    attributes: Vec::new(),
                    dropped_attributes_count: 0,
                    flags: 0,
                    trace_id: tid_bytes.clone(),
                    span_id: sid_bytes.clone(),
                    event_name: String::new(),
                }],
                schema_url: String::new(),
            }],
            schema_url: String::new(),
        }],
    };
    let l_resp = http_req(
        addr,
        "POST",
        "/v1/logs",
        Some("admin-tok"),
        Some("application/x-protobuf"),
        &[],
        &pb_logs.encode_to_vec(),
    );
    assert_eq!(l_resp.status, 200);
    assert_eq!(l_resp.json()["accepted"], 1);

    // 6. Send second identical exception with different hex address & line number -> same group!
    let json_trace_2 = json!({
        "resourceSpans": [{
            "resource": { "attributes": [{ "key": "service.name", "value": { "stringValue": "checkout-svc" } }] },
            "scopeSpans": [{
                "spans": [{
                    "traceId": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    "spanId": "3333333333333333",
                    "name": "SELECT orders",
                    "kind": 3,
                    "startTimeUnixNano": "1700000001000000000",
                    "endTimeUnixNano":   "1700000001050000000",
                    "events": [{
                        "name": "exception",
                        "timeUnixNano": "1700000001040000000",
                        "attributes": [
                            { "key": "exception.type", "value": { "stringValue": "TimeoutError" } },
                            { "key": "exception.message", "value": { "stringValue": "db connection 0x8eee9999 timed out at line 88" } },
                            { "key": "exception.stacktrace", "value": { "stringValue": "at checkout.rs:99\nat pool.rs:19" } }
                        ]
                    }],
                    "status": { "code": 2, "message": "timeout" }
                }]
            }]
        }]
    });
    assert_eq!(
        http_req(
            addr,
            "POST",
            "/v1/traces",
            Some("admin-tok"),
            Some("application/json"),
            &[],
            serde_json::to_vec(&json_trace_2).unwrap().as_slice(),
        )
        .status,
        200
    );

    // 7. Ingest Profile & RUM linked to trace_id
    let p_resp = http_req(
        addr,
        "POST",
        "/v1/profiles",
        Some("admin-tok"),
        Some("application/json"),
        &[],
        serde_json::to_vec(&json!({
            "service": "checkout-svc",
            "trace_id": trace_id,
            "profile_type": "cpu",
            "samples": [
                { "stack": ["main", "handle_checkout", "db_query"], "value": 85 },
                { "stack": ["main", "handle_checkout", "encode_json"], "value": 15 }
            ]
        }))
        .unwrap()
        .as_slice(),
    );
    assert_eq!(p_resp.status, 200);

    let r_resp = http_req(
        addr,
        "POST",
        "/v1/apm/rum",
        Some("admin-tok"),
        Some("application/json"),
        &[],
        serde_json::to_vec(&json!({
            "service": "web-storefront",
            "session_id": "sess-1",
            "page_url": "/checkout",
            "trace_id": trace_id,
            "lcp_ms": 1450.0,
            "inp_ms": 80.0,
            "cls": 0.04,
            "fcp_ms": 620.0,
            "ttfb_ms": 180.0
        }))
        .unwrap()
        .as_slice(),
    );
    assert_eq!(r_resp.status, 200);

    // 8. Query APM endpoints & assert waterfall, service map, errors, flamegraph, RUM
    let svcs = http_req(
        addr,
        "GET",
        "/v1/apm/services",
        Some("admin-tok"),
        None,
        &[],
        &[],
    )
    .json();
    let svc_names: Vec<&str> = svcs["services"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|s| s["service"].as_str())
        .collect();
    assert!(svc_names.contains(&"api-gateway"));
    assert!(svc_names.contains(&"checkout-svc"));

    let detail = http_req(
        addr,
        "GET",
        &format!("/v1/apm/traces/{trace_id}"),
        Some("admin-tok"),
        None,
        &[],
        &[],
    )
    .json();
    assert_eq!(detail["spans"].as_array().unwrap().len(), 2);
    assert_eq!(detail["spans"][1]["depth"], 1);
    assert_eq!(detail["logs"].as_array().unwrap().len(), 1);
    assert_eq!(detail["profiles"].as_array().unwrap().len(), 1);

    let map = http_req(
        addr,
        "GET",
        "/v1/apm/service-map",
        Some("admin-tok"),
        None,
        &[],
        &[],
    )
    .json();
    let edge_keys: Vec<&str> = map["edges"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|e| e["edge_key"].as_str())
        .collect();
    assert!(edge_keys.contains(&"api-gateway->checkout-svc|service"));
    assert!(
        edge_keys.contains(&"api-gateway->postgresql|db")
            || edge_keys.contains(&"checkout-svc->postgresql|db")
    );

    // Bucketed RED metrics over a window that ends just after the test spans.
    let ts = http_req(
        addr,
        "GET",
        "/v1/apm/timeseries?range=15m&end_us=1700000001000000&buckets=10&service=checkout-svc",
        Some("admin-tok"),
        None,
        &[],
        &[],
    )
    .json();
    assert_eq!(ts["series"].as_array().unwrap().len(), 10);
    assert_eq!(ts["truncated"], false);
    assert!(ts["totals"]["requests"].as_u64().unwrap() >= 1);
    assert!(ts["totals"]["errors"].as_u64().unwrap() >= 1);
    let hist_total: u64 = ts["histogram"]
        .as_array()
        .unwrap()
        .iter()
        .map(|b| b["count"].as_u64().unwrap())
        .sum();
    assert_eq!(hist_total, ts["totals"]["requests"].as_u64().unwrap());
    assert!(
        ts["operations"]
            .as_array()
            .unwrap()
            .iter()
            .any(|o| o["operation"] == "SELECT orders")
    );
    assert!(
        ts["services"]
            .as_array()
            .unwrap()
            .iter()
            .any(|s| s["service"] == "api-gateway")
    );
    let windowed = http_req(
        addr,
        "GET",
        "/v1/apm/traces?range=15m&end_us=1700000001000000",
        Some("admin-tok"),
        None,
        &[],
        &[],
    )
    .json();
    assert!(!windowed["traces"].as_array().unwrap().is_empty());
    let outside = http_req(
        addr,
        "GET",
        "/v1/apm/traces?range=15m&end_us=1600000000000000",
        Some("admin-tok"),
        None,
        &[],
        &[],
    )
    .json();
    assert!(outside["traces"].as_array().unwrap().is_empty());

    let errs = http_req(
        addr,
        "GET",
        "/v1/apm/errors",
        Some("admin-tok"),
        None,
        &[],
        &[],
    )
    .json();
    let timeout_group = errs["errors"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["error_type"] == "TimeoutError")
        .expect("grouped TimeoutError");
    assert_eq!(timeout_group["occurrences"], 2);
    let fp = timeout_group["fingerprint"].as_str().unwrap();
    let upd = http_req(
        addr,
        "POST",
        &format!("/v1/apm/errors/{fp}/status"),
        Some("admin-tok"),
        Some("application/json"),
        &[],
        br#"{"status":"resolved"}"#,
    );
    assert_eq!(upd.status, 200);
    assert_eq!(upd.json()["status"], "resolved");

    let profs = http_req(
        addr,
        "GET",
        "/v1/apm/profiles",
        Some("admin-tok"),
        None,
        &[],
        &[],
    )
    .json();
    assert_eq!(profs["flamegraph"]["value"], 100);

    let rum = http_req(
        addr,
        "GET",
        "/v1/apm/rum",
        Some("admin-tok"),
        None,
        &[],
        &[],
    )
    .json();
    assert_eq!(rum["total_beacons"], 1);
    assert_eq!(rum["vitals"]["p75_lcp_ms"], 1450.0);
    assert_eq!(rum["distribution"]["lcp"]["good"], 1);
    assert_eq!(rum["distribution"]["lcp"]["poor"], 0);
}

#[test]
fn otlp_grpc_tail_sampling_and_synthetics() {
    let dir = TempDir::new().unwrap();
    let server = start_server(dir.path());
    let http_addr = server.http_address().unwrap();
    let grpc_addr = server.grpc_address().unwrap();

    // 1. Enable tail-based sampling: keep errors + spans >= 200ms, 0% baseline for fast OK spans
    let put_samp = http_req(
        http_addr,
        "PUT",
        "/v1/apm/sampling",
        Some("admin-tok"),
        Some("application/json"),
        &[],
        serde_json::to_vec(&json!({
            "enabled": true,
            "keep_errors": true,
            "min_latency_ms": 200,
            "baseline_rate": 0.0,
            "max_buffered_traces": 256,
            "decision_wait_ms": 500
        }))
        .unwrap()
        .as_slice(),
    );
    assert_eq!(put_samp.status, 200);

    // 2. Drive OTLP/gRPC clients (Trace, Metrics, Logs)
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let channel = Channel::from_shared(format!("http://{grpc_addr}"))
            .unwrap()
            .connect()
            .await
            .unwrap();

        // Unauthenticated gRPC rejected
        let mut unauth_trace = TraceServiceClient::new(channel.clone());
        let err = unauth_trace
            .export(Request::new(ExportTraceServiceRequest::default()))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unauthenticated);

        let bearer: MetadataValue<_> = "Bearer admin-tok".parse().unwrap();
        let mut trace_client = TraceServiceClient::new(channel.clone());
        let mut req = Request::new(ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                resource: Some(Resource {
                    attributes: vec![kv_str("service.name", "grpc-svc")],
                    dropped_attributes_count: 0,
                    entity_refs: Vec::new(),
                }),
                scope_spans: vec![ScopeSpans {
                    scope: None,
                    spans: vec![
                        // Fast healthy span -> dropped by tail sampling
                        Span {
                            trace_id: vec![0xaa; 16],
                            span_id: vec![0x01; 8],
                            name: "fast-health".to_owned(),
                            kind: 2,
                            start_time_unix_nano: 1_700_000_000_000_000_000,
                            end_time_unix_nano: 1_700_000_000_005_000_000,
                            status: Some(Status {
                                message: String::new(),
                                code: 1,
                            }),
                            ..Default::default()
                        },
                        // Slow healthy span (350ms >= 200ms) -> kept
                        Span {
                            trace_id: vec![0xbb; 16],
                            span_id: vec![0x02; 8],
                            name: "slow-report".to_owned(),
                            kind: 2,
                            start_time_unix_nano: 1_700_000_000_000_000_000,
                            end_time_unix_nano: 1_700_000_000_350_000_000,
                            status: Some(Status {
                                message: String::new(),
                                code: 1,
                            }),
                            ..Default::default()
                        },
                        // Fast ERROR span -> kept
                        Span {
                            trace_id: vec![0xcc; 16],
                            span_id: vec![0x03; 8],
                            name: "boom".to_owned(),
                            kind: 2,
                            start_time_unix_nano: 1_700_000_000_000_000_000,
                            end_time_unix_nano: 1_700_000_000_010_000_000,
                            events: vec![Event {
                                time_unix_nano: 1_700_000_000_009_000_000,
                                name: "exception".to_owned(),
                                attributes: vec![kv_str("exception.message", "grpc boom")],
                                dropped_attributes_count: 0,
                            }],
                            status: Some(Status {
                                message: "grpc error".to_owned(),
                                code: 2,
                            }),
                            ..Default::default()
                        },
                    ],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        });
        req.metadata_mut().insert("authorization", bearer.clone());
        let resp = trace_client.export(req).await.unwrap().into_inner();
        assert_eq!(resp.partial_success.unwrap().rejected_spans, 1);

        let mut metric_client = MetricsServiceClient::new(channel.clone());
        let mut mreq = Request::new(ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                resource: Some(Resource {
                    attributes: vec![kv_str("service.name", "grpc-svc")],
                    dropped_attributes_count: 0,
                    entity_refs: Vec::new(),
                }),
                scope_metrics: vec![ScopeMetrics {
                    scope: None,
                    metrics: vec![Metric {
                        name: "grpc.calls".to_owned(),
                        description: String::new(),
                        unit: "1".to_owned(),
                        data: Some(MetricData::Gauge(Gauge {
                            data_points: vec![NumberDataPoint {
                                time_unix_nano: 1_700_000_000_000_000_000,
                                value: Some(NumberVal::AsInt(7)),
                                ..Default::default()
                            }],
                        })),
                        metadata: Vec::new(),
                    }],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        });
        mreq.metadata_mut().insert("authorization", bearer.clone());
        metric_client.export(mreq).await.unwrap();

        let mut logs_client = LogsServiceClient::new(channel);
        let mut lreq = Request::new(ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: Some(Resource {
                    attributes: vec![kv_str("service.name", "grpc-svc")],
                    dropped_attributes_count: 0,
                    entity_refs: Vec::new(),
                }),
                scope_logs: vec![ScopeLogs {
                    scope: None,
                    log_records: vec![LogRecord {
                        time_unix_nano: 1_700_000_000_000_000_000,
                        severity_number: 9,
                        severity_text: "INFO".to_owned(),
                        body: Some(AnyValue {
                            value: Some(AnyVal::StringValue("grpc log ok".to_owned())),
                        }),
                        trace_id: vec![0xbb; 16],
                        ..Default::default()
                    }],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        });
        lreq.metadata_mut().insert("authorization", bearer);
        logs_client.export(lreq).await.unwrap();
    });

    // Verify fast trace `aa...` was dropped, slow `bb...` and error `cc...` were stored
    let traces = http_req(
        http_addr,
        "GET",
        "/v1/apm/traces",
        Some("admin-tok"),
        None,
        &[],
        &[],
    )
    .json();
    let tids: Vec<&str> = traces["traces"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|t| t["trace_id"].as_str())
        .collect();
    assert!(!tids.contains(&"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"));
    assert!(tids.contains(&"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"));
    assert!(tids.contains(&"cccccccccccccccccccccccccccccccc"));

    // 3. Synthetic HTTP Monitor (passing + failing)
    let ok_mon = http_req(
        http_addr,
        "POST",
        "/v1/apm/synthetics",
        Some("admin-tok"),
        Some("application/json"),
        &[],
        serde_json::to_vec(&json!({
            "name": "Health Probe",
            "kind": "http",
            "target": format!("http://{http_addr}/v1/health"),
            "method": "GET",
            "expected_status": 200,
            "assert_body_contains": "ok"
        }))
        .unwrap()
        .as_slice(),
    );
    assert_eq!(ok_mon.status, 200);
    let fail_mon = http_req(
        http_addr,
        "POST",
        "/v1/apm/synthetics",
        Some("admin-tok"),
        Some("application/json"),
        &[],
        serde_json::to_vec(&json!({
            "name": "Missing Route Probe",
            "kind": "http",
            "target": format!("http://{http_addr}/v1/does-not-exist"),
            "method": "GET",
            "expected_status": 200
        }))
        .unwrap()
        .as_slice(),
    );
    assert_eq!(fail_mon.status, 200);

    let run = http_req(
        http_addr,
        "POST",
        "/v1/apm/synthetics/run",
        Some("admin-tok"),
        Some("application/json"),
        &[],
        b"{}",
    );
    assert_eq!(run.status, 200);
    let runs = run.json()["runs"].as_array().unwrap().clone();
    assert_eq!(runs.len(), 2);
    assert!(
        runs.iter()
            .any(|r| r["monitor_name"] == "Health Probe" && r["status"] == "ok")
    );
    assert!(
        runs.iter()
            .any(|r| r["monitor_name"] == "Missing Route Probe" && r["status"] == "fail")
    );
}
