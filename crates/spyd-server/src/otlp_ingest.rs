//! Native OpenTelemetry OTLP/HTTP & OTLP/gRPC ingestion, tail-based sampling,
//! service dependency edge extraction, error grouping, profiling, and RUM intake.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::io::Read;
use std::sync::Arc;

use base64::Engine as _;
use flate2::read::GzDecoder;
use parking_lot::Mutex;
use prost::Message as _;
use serde::{Deserialize, Serialize};
use serde_json::{Value as JsonValue, json};
use sha2::{Digest, Sha256};
use spyd_core::types::datum::Value;
use spyd_core::{SpydError, SpydResult};
use spyd_query::Database;
use spyd_query::security::Session;

/// Generated OpenTelemetry Protocol (OTLP) v1 protobuf types and tonic service traits.
pub mod opentelemetry {
    pub mod proto {
        pub mod common {
            pub mod v1 {
                #![allow(clippy::all, missing_docs)]
                tonic::include_proto!("opentelemetry.proto.common.v1");
            }
        }
        pub mod resource {
            pub mod v1 {
                #![allow(clippy::all, missing_docs)]
                tonic::include_proto!("opentelemetry.proto.resource.v1");
            }
        }
        pub mod trace {
            pub mod v1 {
                #![allow(clippy::all, missing_docs)]
                tonic::include_proto!("opentelemetry.proto.trace.v1");
            }
        }
        pub mod metrics {
            pub mod v1 {
                #![allow(clippy::all, missing_docs)]
                tonic::include_proto!("opentelemetry.proto.metrics.v1");
            }
        }
        pub mod logs {
            pub mod v1 {
                #![allow(clippy::all, missing_docs)]
                tonic::include_proto!("opentelemetry.proto.logs.v1");
            }
        }
        pub mod collector {
            pub mod trace {
                pub mod v1 {
                    #![allow(clippy::all, missing_docs)]
                    tonic::include_proto!("opentelemetry.proto.collector.trace.v1");
                }
            }
            pub mod metrics {
                pub mod v1 {
                    #![allow(clippy::all, missing_docs)]
                    tonic::include_proto!("opentelemetry.proto.collector.metrics.v1");
                }
            }
            pub mod logs {
                pub mod v1 {
                    #![allow(clippy::all, missing_docs)]
                    tonic::include_proto!("opentelemetry.proto.collector.logs.v1");
                }
            }
        }
    }
}

pub use opentelemetry::proto;

use proto::collector::logs::v1::{
    ExportLogsPartialSuccess, ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use proto::collector::metrics::v1::{
    ExportMetricsPartialSuccess, ExportMetricsServiceRequest, ExportMetricsServiceResponse,
};
use proto::collector::trace::v1::{
    ExportTracePartialSuccess, ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use proto::common::v1::{AnyValue, KeyValue, any_value::Value as ProtoAnyVal};
use proto::logs::v1::LogRecord;
use proto::metrics::v1::metric::Data as MetricData;
use proto::trace::v1::Span;

const OBSERVABILITY_TABLES: &[&str] = &[
    "otel_traces",
    "otel_metrics",
    "otel_logs",
    "otel_service_edges",
    "otel_error_groups",
    "otel_profiles",
    "otel_rum",
    "otel_synthetics_monitors",
    "otel_synthetics_runs",
];

/// Configurable tail-based sampling policy for OTLP trace intake.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TailSamplingPolicy {
    pub enabled: bool,
    pub keep_errors: bool,
    pub min_latency_ms: Option<u64>,
    pub baseline_rate: f64,
    pub max_buffered_traces: usize,
    pub decision_wait_ms: u64,
}

impl Default for TailSamplingPolicy {
    fn default() -> Self {
        Self {
            enabled: false,
            keep_errors: true,
            min_latency_ms: Some(500),
            baseline_rate: 1.0,
            max_buffered_traces: 4096,
            decision_wait_ms: 2000,
        }
    }
}

impl TailSamplingPolicy {
    pub fn validate(&self) -> SpydResult<()> {
        if !self.baseline_rate.is_finite() || !(0.0..=1.0).contains(&self.baseline_rate) {
            return Err(SpydError::InvalidArgument(
                "tail sampling `baseline_rate` must be within [0.0, 1.0]".to_owned(),
            ));
        }
        if self.max_buffered_traces == 0 || self.max_buffered_traces > 262_144 {
            return Err(SpydError::InvalidArgument(
                "tail sampling `max_buffered_traces` must be in 1..=262144".to_owned(),
            ));
        }
        Ok(())
    }
}

#[derive(Default)]
struct SamplerState {
    policy: TailSamplingPolicy,
    decisions: HashMap<String, bool>,
    order: VecDeque<String>,
}

/// Thread-safe, bounded tail-based trace sampler shared across HTTP and gRPC listeners.
pub struct TailSampler {
    inner: Mutex<SamplerState>,
}

impl Default for TailSampler {
    fn default() -> Self {
        Self::new(TailSamplingPolicy::default())
    }
}

impl TailSampler {
    pub fn new(policy: TailSamplingPolicy) -> Self {
        Self {
            inner: Mutex::new(SamplerState {
                policy,
                decisions: HashMap::new(),
                order: VecDeque::new(),
            }),
        }
    }

    pub fn policy(&self) -> TailSamplingPolicy {
        self.inner.lock().policy.clone()
    }

    pub fn set_policy(&self, policy: TailSamplingPolicy) -> SpydResult<()> {
        policy.validate()?;
        let mut guard = self.inner.lock();
        guard.policy = policy;
        guard.decisions.clear();
        guard.order.clear();
        Ok(())
    }

    /// Evaluate incoming spans grouped by trace_id. Error/slow spans force keeping the whole trace.
    pub fn filter_spans(&self, spans: Vec<NormalizedSpan>) -> (Vec<NormalizedSpan>, usize) {
        let total = spans.len();
        if total == 0 {
            return (spans, 0);
        }
        let mut guard = self.inner.lock();
        if !guard.policy.enabled {
            return (spans, 0);
        }
        let policy = guard.policy.clone();
        let mut trace_criteria: HashMap<String, (bool, bool)> = HashMap::new();
        for s in &spans {
            let entry = trace_criteria
                .entry(s.trace_id.clone())
                .or_insert((false, false));
            if s.status == "ERROR" {
                entry.0 = true;
            }
            if let Some(min_ms) = policy.min_latency_ms
                && s.duration_ms >= min_ms as f64
            {
                entry.1 = true;
            }
        }
        let mut kept_map: HashMap<String, bool> = HashMap::new();
        for (trace_id, (has_error, is_slow)) in trace_criteria {
            let forced_keep = (policy.keep_errors && has_error) || is_slow;
            let decision = if forced_keep {
                true
            } else if let Some(&prev) = guard.decisions.get(&trace_id) {
                prev
            } else {
                deterministic_keep(&trace_id, policy.baseline_rate)
            };
            if forced_keep || !guard.decisions.contains_key(&trace_id) {
                if !guard.decisions.contains_key(&trace_id) {
                    if guard.order.len() >= policy.max_buffered_traces
                        && let Some(oldest) = guard.order.pop_front()
                    {
                        guard.decisions.remove(&oldest);
                    }
                    guard.order.push_back(trace_id.clone());
                }
                guard.decisions.insert(trace_id.clone(), decision);
            }
            kept_map.insert(trace_id, decision);
        }
        let mut out = Vec::with_capacity(total);
        let mut dropped = 0usize;
        for s in spans {
            if *kept_map.get(&s.trace_id).unwrap_or(&true) {
                out.push(s);
            } else {
                dropped += 1;
            }
        }
        (out, dropped)
    }
}

fn deterministic_keep(trace_id: &str, rate: f64) -> bool {
    if rate >= 1.0 {
        return true;
    }
    if rate <= 0.0 {
        return false;
    }
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for b in trace_id.as_bytes() {
        hash ^= u64::from(*b);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    let frac = (hash as f64) / (u64::MAX as f64);
    frac < rate
}

/// Idempotently creates all canonical observability/APM collections on `database`.
pub fn ensure_observability_schema(database: &Database, session: &Session) -> SpydResult<()> {
    {
        let catalog = database.catalog();
        if OBSERVABILITY_TABLES
            .iter()
            .all(|table| catalog.collection_in("public", table).is_some())
        {
            return Ok(());
        }
    }
    const DDLS: &[&str] = &[
        "create collection if not exists otel_traces {
            id: u64 primary auto_increment,
            trace_id: string(64) not_null,
            span_id: string(32) not_null,
            parent_span_id: string(32),
            service: string(128) not_null,
            operation: string(256) not_null,
            kind: string(32) not_null,
            start_time_us: i64 not_null,
            end_time_us: i64 not_null,
            duration_ms: f64 not_null,
            status: string(32) not_null,
            status_message: text,
            attributes: json,
            events: json,
            links: json,
            resource: json,
            scope: text,
            index idx_ot_trace on (trace_id),
            index idx_ot_service on (service),
            index idx_ot_start on (start_time_us),
            index ft_ot_traces on (operation, status_message) using fulltext
        }",
        "create collection if not exists otel_metrics {
            id: u64 primary auto_increment,
            name: string(256) not_null,
            service: string(128) not_null,
            metric_type: string(32) not_null,
            unit: string(64),
            description: text,
            ts_us: i64 not_null,
            value: f64 not_null,
            count: u64,
            sum: f64,
            min: f64,
            max: f64,
            buckets: json,
            quantiles: json,
            attributes: json,
            resource: json,
            index idx_om_name on (name),
            index idx_om_service on (service),
            index idx_om_ts on (ts_us)
        }",
        "create collection if not exists otel_logs {
            id: u64 primary auto_increment,
            ts_us: i64 not_null,
            observed_ts_us: i64 not_null,
            severity: string(32) not_null,
            severity_num: u32 not_null,
            service: string(128) not_null,
            trace_id: string(64),
            span_id: string(32),
            event_name: string(128),
            body: text not_null,
            attributes: json,
            resource: json,
            index idx_ol_ts on (ts_us),
            index idx_ol_trace on (trace_id),
            index idx_ol_service on (service),
            index ft_ol_body on (body) using fulltext
        }",
        "create collection if not exists otel_service_edges {
            edge_key: string(256) primary,
            source_service: string(128) not_null,
            target_service: string(128) not_null,
            edge_kind: string(32) not_null,
            calls: u64 not_null,
            errors: u64 not_null,
            total_duration_ms: f64 not_null,
            max_duration_ms: f64 not_null,
            last_seen_us: i64 not_null,
            index idx_ose_src on (source_service)
        }",
        "create collection if not exists otel_error_groups {
            fingerprint: string(64) primary,
            service: string(128) not_null,
            error_type: string(128) not_null,
            message: text not_null,
            stacktrace: text,
            occurrences: u64 not_null,
            first_seen_us: i64 not_null,
            last_seen_us: i64 not_null,
            sample_trace_id: string(64),
            sample_span_id: string(32),
            status: string(32) not_null,
            index idx_oeg_svc on (service)
        }",
        "create collection if not exists otel_profiles {
            id: u64 primary auto_increment,
            service: string(128) not_null,
            trace_id: string(64),
            span_id: string(32),
            profile_type: string(32) not_null,
            ts_us: i64 not_null,
            duration_ms: u64 not_null,
            unit: string(32) not_null,
            total_value: u64 not_null,
            samples: json not_null,
            index idx_op_svc on (service),
            index idx_op_trace on (trace_id),
            index idx_op_ts on (ts_us)
        }",
        "create collection if not exists otel_rum {
            id: u64 primary auto_increment,
            service: string(128) not_null,
            session_id: string(64) not_null,
            page_url: string(512) not_null,
            trace_id: string(64),
            ts_us: i64 not_null,
            lcp_ms: f64,
            inp_ms: f64,
            cls: f64,
            fcp_ms: f64,
            ttfb_ms: f64,
            user_agent: string(256),
            country: string(64),
            error_message: text,
            error_stack: text,
            index idx_orum_svc on (service),
            index idx_orum_ts on (ts_us),
            index idx_orum_trace on (trace_id)
        }",
        "create collection if not exists otel_synthetics_monitors {
            id: u64 primary auto_increment,
            name: string(128) not_null,
            kind: string(32) not_null,
            target: string(512) not_null,
            method: string(16) not_null,
            expected_status: u16,
            assert_body_contains: string(256),
            interval_secs: u64 not_null,
            timeout_ms: u64 not_null,
            enabled: bool not_null,
            created_at_us: i64 not_null
        }",
        "create collection if not exists otel_synthetics_runs {
            id: u64 primary auto_increment,
            monitor_id: u64 not_null,
            monitor_name: string(128) not_null,
            status: string(16) not_null,
            http_status: u16,
            latency_ms: f64 not_null,
            error: text,
            ts_us: i64 not_null,
            index idx_osr_mon on (monitor_id),
            index idx_osr_ts on (ts_us)
        }",
    ];
    for ddl in DDLS {
        database.execute_as(session, ddl)?;
    }
    Ok(())
}

/// Normalized span ready for SpydDB insertion and service-edge/error extraction.
#[derive(Debug, Clone)]
pub struct NormalizedSpan {
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: String,
    pub service: String,
    pub operation: String,
    pub kind: String,
    pub start_time_us: i64,
    pub end_time_us: i64,
    pub duration_ms: f64,
    pub status: String,
    pub status_message: String,
    pub attributes: JsonValue,
    pub events: JsonValue,
    pub links: JsonValue,
    pub resource: JsonValue,
    pub scope: String,
}

#[derive(Debug, Clone)]
pub struct NormalizedMetric {
    pub name: String,
    pub service: String,
    pub metric_type: String,
    pub unit: String,
    pub description: String,
    pub ts_us: i64,
    pub value: f64,
    pub count: Option<u64>,
    pub sum: Option<f64>,
    pub min: Option<f64>,
    pub max: Option<f64>,
    pub buckets: JsonValue,
    pub quantiles: JsonValue,
    pub attributes: JsonValue,
    pub resource: JsonValue,
}

#[derive(Debug, Clone)]
pub struct NormalizedLog {
    pub ts_us: i64,
    pub observed_ts_us: i64,
    pub severity: String,
    pub severity_num: u32,
    pub service: String,
    pub trace_id: String,
    pub span_id: String,
    pub event_name: String,
    pub body: String,
    pub attributes: JsonValue,
    pub resource: JsonValue,
}

/// Decompresses `Content-Encoding: gzip` payloads strictly bounded by `max_bytes`.
pub fn decompress_gzip_bounded(
    raw: &[u8],
    max_bytes: usize,
) -> std::result::Result<Vec<u8>, (u16, String)> {
    let decoder = GzDecoder::new(raw);
    let mut bounded = decoder.take((max_bytes.saturating_add(1)) as u64);
    let mut out = Vec::new();
    if let Err(err) = bounded.read_to_end(&mut out) {
        return Err((400, format!("invalid gzip payload: {err}")));
    }
    if out.len() > max_bytes {
        return Err((
            413,
            format!("decompressed OTLP payload exceeds limit of {max_bytes} bytes"),
        ));
    }
    Ok(out)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OtlpFormat {
    Json,
    Protobuf,
}

pub fn detect_otlp_format(content_type: Option<&str>) -> std::result::Result<OtlpFormat, String> {
    let media = content_type
        .unwrap_or("")
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    match media.as_str() {
        "application/json" => Ok(OtlpFormat::Json),
        "application/x-protobuf" | "application/protobuf" => Ok(OtlpFormat::Protobuf),
        other => Err(format!(
            "unsupported Content-Type `{other}`; expected application/json or application/x-protobuf"
        )),
    }
}

/// Encodes lowercase hex bytes.
pub fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn json_id_to_hex(val: Option<&JsonValue>, expected_len: usize) -> String {
    let Some(s) = val.and_then(|v| v.as_str()) else {
        return String::new();
    };
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    if trimmed.len() == expected_len * 2 && trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        return trimmed.to_ascii_lowercase();
    }
    if let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(trimmed) {
        return encode_hex(&bytes);
    }
    if trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        return trimmed.to_ascii_lowercase();
    }
    trimmed.to_owned()
}

fn json_u64(val: Option<&JsonValue>) -> u64 {
    match val {
        Some(JsonValue::Number(n)) => n
            .as_u64()
            .or_else(|| n.as_f64().map(|f| f.max(0.0) as u64))
            .unwrap_or(0),
        Some(JsonValue::String(s)) => s.trim().parse::<u64>().unwrap_or(0),
        _ => 0,
    }
}

fn nanos_to_micros(nanos: u64) -> i64 {
    (nanos / 1000).min(i64::MAX as u64) as i64
}

fn proto_any_to_json(val: Option<&AnyValue>) -> JsonValue {
    let Some(val) = val else {
        return JsonValue::Null;
    };
    match &val.value {
        Some(ProtoAnyVal::StringValue(s)) => JsonValue::String(s.clone()),
        Some(ProtoAnyVal::BoolValue(b)) => JsonValue::Bool(*b),
        Some(ProtoAnyVal::IntValue(i)) => JsonValue::Number((*i).into()),
        Some(ProtoAnyVal::DoubleValue(d)) => serde_json::Number::from_f64(*d)
            .map(JsonValue::Number)
            .unwrap_or(JsonValue::Null),
        Some(ProtoAnyVal::ArrayValue(arr)) => JsonValue::Array(
            arr.values
                .iter()
                .map(|v| proto_any_to_json(Some(v)))
                .collect(),
        ),
        Some(ProtoAnyVal::KvlistValue(kv)) => JsonValue::Object(
            kv.values
                .iter()
                .map(|item| (item.key.clone(), proto_any_to_json(item.value.as_ref())))
                .collect(),
        ),
        Some(ProtoAnyVal::BytesValue(b)) => JsonValue::String(encode_hex(b)),
        None => JsonValue::Null,
    }
}

fn proto_kvs_to_map(kvs: &[KeyValue]) -> serde_json::Map<String, JsonValue> {
    let mut map = serde_json::Map::with_capacity(kvs.len());
    for kv in kvs {
        map.insert(kv.key.clone(), proto_any_to_json(kv.value.as_ref()));
    }
    map
}

fn json_any_to_plain(val: Option<&JsonValue>) -> JsonValue {
    let Some(v) = val else {
        return JsonValue::Null;
    };
    let Some(obj) = v.as_object() else {
        return v.clone();
    };
    if let Some(s) = obj.get("stringValue").or_else(|| obj.get("string_value")) {
        return s.clone();
    }
    if let Some(b) = obj.get("boolValue").or_else(|| obj.get("bool_value")) {
        return b.clone();
    }
    if let Some(i) = obj.get("intValue").or_else(|| obj.get("int_value")) {
        if let Some(s) = i.as_str()
            && let Ok(parsed) = s.parse::<i64>()
        {
            return JsonValue::Number(parsed.into());
        }
        return i.clone();
    }
    if let Some(d) = obj.get("doubleValue").or_else(|| obj.get("double_value")) {
        return d.clone();
    }
    if let Some(arr) = obj.get("arrayValue").or_else(|| obj.get("array_value")) {
        let items = arr
            .get("values")
            .and_then(|x| x.as_array())
            .map(|list| list.iter().map(|it| json_any_to_plain(Some(it))).collect())
            .unwrap_or_default();
        return JsonValue::Array(items);
    }
    if let Some(kv) = obj.get("kvlistValue").or_else(|| obj.get("kvlist_value")) {
        let items = kv
            .get("values")
            .and_then(|x| x.as_array())
            .map(|list| json_kvs_to_map(list))
            .unwrap_or_default();
        return JsonValue::Object(items);
    }
    if let Some(b) = obj.get("bytesValue").or_else(|| obj.get("bytes_value")) {
        return b.clone();
    }
    v.clone()
}

fn json_kvs_to_map(kvs: &[JsonValue]) -> serde_json::Map<String, JsonValue> {
    let mut map = serde_json::Map::with_capacity(kvs.len());
    for kv in kvs {
        let Some(obj) = kv.as_object() else { continue };
        let Some(k) = obj.get("key").and_then(|x| x.as_str()) else {
            continue;
        };
        map.insert(k.to_owned(), json_any_to_plain(obj.get("value")));
    }
    map
}

fn service_from_resource(res_map: &serde_json::Map<String, JsonValue>) -> String {
    res_map
        .get("service.name")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .unwrap_or("unknown-service")
        .to_owned()
}

fn span_kind_label(raw: i32) -> &'static str {
    match raw {
        1 => "INTERNAL",
        2 => "SERVER",
        3 => "CLIENT",
        4 => "PRODUCER",
        5 => "CONSUMER",
        _ => "UNSPECIFIED",
    }
}

fn json_span_kind_label(val: Option<&JsonValue>) -> &'static str {
    match val {
        Some(JsonValue::Number(n)) => span_kind_label(n.as_i64().unwrap_or(0) as i32),
        Some(JsonValue::String(s)) => {
            let up = s.trim().to_ascii_uppercase();
            if up.contains("SERVER") {
                "SERVER"
            } else if up.contains("CLIENT") {
                "CLIENT"
            } else if up.contains("PRODUCER") {
                "PRODUCER"
            } else if up.contains("CONSUMER") {
                "CONSUMER"
            } else if up.contains("INTERNAL") {
                "INTERNAL"
            } else if let Ok(code) = up.parse::<i32>() {
                span_kind_label(code)
            } else {
                "UNSPECIFIED"
            }
        }
        _ => "UNSPECIFIED",
    }
}

fn status_code_label(raw: i32) -> &'static str {
    match raw {
        1 => "OK",
        2 => "ERROR",
        _ => "UNSET",
    }
}

fn json_status_code_label(val: Option<&JsonValue>) -> &'static str {
    match val {
        Some(JsonValue::Number(n)) => status_code_label(n.as_i64().unwrap_or(0) as i32),
        Some(JsonValue::String(s)) => {
            let up = s.trim().to_ascii_uppercase();
            if up.contains("ERROR") {
                "ERROR"
            } else if up.contains("OK") {
                "OK"
            } else if let Ok(code) = up.parse::<i32>() {
                status_code_label(code)
            } else {
                "UNSET"
            }
        }
        _ => "UNSET",
    }
}

fn severity_from_num(num: u32) -> &'static str {
    match num {
        1..=4 => "TRACE",
        5..=8 => "DEBUG",
        9..=12 => "INFO",
        13..=16 => "WARN",
        17..=20 => "ERROR",
        21..=24 => "FATAL",
        _ => "INFO",
    }
}

fn parse_severity_num(val: Option<&JsonValue>, text: &str) -> u32 {
    match val {
        Some(JsonValue::Number(n)) => n.as_u64().unwrap_or(9) as u32,
        Some(JsonValue::String(s)) => {
            let up = s.trim().to_ascii_uppercase();
            if let Ok(n) = up.parse::<u32>() {
                return n;
            }
            severity_word_to_num(&up)
        }
        _ => severity_word_to_num(&text.trim().to_ascii_uppercase()),
    }
}

fn severity_word_to_num(up: &str) -> u32 {
    if up.contains("FATAL") {
        21
    } else if up.contains("ERROR") {
        17
    } else if up.contains("WARN") {
        13
    } else if up.contains("DEBUG") {
        5
    } else if up.contains("TRACE") {
        1
    } else {
        9
    }
}

/// Converts a protobuf `ExportTraceServiceRequest` into normalized spans.
pub fn normalize_proto_traces(req: &ExportTraceServiceRequest) -> Vec<NormalizedSpan> {
    let mut out = Vec::new();
    for rs in &req.resource_spans {
        let res_map = rs
            .resource
            .as_ref()
            .map(|r| proto_kvs_to_map(&r.attributes))
            .unwrap_or_default();
        let service = service_from_resource(&res_map);
        let res_json = JsonValue::Object(res_map);
        for ss in &rs.scope_spans {
            let scope = ss
                .scope
                .as_ref()
                .map(|sc| sc.name.clone())
                .unwrap_or_default();
            for span in &ss.spans {
                out.push(normalize_proto_span(span, &service, &res_json, &scope));
            }
        }
    }
    out
}

fn normalize_proto_span(
    span: &Span,
    service: &str,
    resource: &JsonValue,
    scope: &str,
) -> NormalizedSpan {
    let start_us = nanos_to_micros(span.start_time_unix_nano);
    let end_us = nanos_to_micros(span.end_time_unix_nano);
    let duration_ms = ((span
        .end_time_unix_nano
        .saturating_sub(span.start_time_unix_nano)) as f64)
        / 1_000_000.0;
    let status_code = span.status.as_ref().map(|s| s.code).unwrap_or(0);
    let status_message = span
        .status
        .as_ref()
        .map(|s| s.message.clone())
        .unwrap_or_default();
    let events = JsonValue::Array(
        span.events
            .iter()
            .map(|ev| {
                json!({
                    "name": ev.name,
                    "time_us": nanos_to_micros(ev.time_unix_nano),
                    "attributes": JsonValue::Object(proto_kvs_to_map(&ev.attributes))
                })
            })
            .collect(),
    );
    let links = JsonValue::Array(
        span.links
            .iter()
            .map(|lk| {
                json!({
                    "trace_id": encode_hex(&lk.trace_id),
                    "span_id": encode_hex(&lk.span_id),
                    "attributes": JsonValue::Object(proto_kvs_to_map(&lk.attributes))
                })
            })
            .collect(),
    );
    NormalizedSpan {
        trace_id: encode_hex(&span.trace_id),
        span_id: encode_hex(&span.span_id),
        parent_span_id: encode_hex(&span.parent_span_id),
        service: service.to_owned(),
        operation: if span.name.is_empty() {
            "unnamed".to_owned()
        } else {
            span.name.clone()
        },
        kind: span_kind_label(span.kind).to_owned(),
        start_time_us: start_us,
        end_time_us: end_us.max(start_us),
        duration_ms,
        status: status_code_label(status_code).to_owned(),
        status_message,
        attributes: JsonValue::Object(proto_kvs_to_map(&span.attributes)),
        events,
        links,
        resource: resource.clone(),
        scope: scope.to_owned(),
    }
}

/// Parses an OTLP JSON trace request into normalized spans.
pub fn parse_json_traces(bytes: &[u8]) -> std::result::Result<Vec<NormalizedSpan>, String> {
    let root: JsonValue =
        serde_json::from_slice(bytes).map_err(|e| format!("invalid OTLP JSON traces: {e}"))?;
    let rs_list = root
        .get("resourceSpans")
        .or_else(|| root.get("resource_spans"))
        .and_then(|v| v.as_array())
        .ok_or_else(|| "missing `resourceSpans` array".to_owned())?;
    let mut out = Vec::new();
    for rs in rs_list {
        let res_attrs = rs
            .get("resource")
            .and_then(|r| r.get("attributes"))
            .and_then(|a| a.as_array())
            .map(|a| json_kvs_to_map(a))
            .unwrap_or_default();
        let service = service_from_resource(&res_attrs);
        let res_json = JsonValue::Object(res_attrs);
        let ss_list = rs
            .get("scopeSpans")
            .or_else(|| rs.get("scope_spans"))
            .or_else(|| rs.get("instrumentationLibrarySpans"))
            .and_then(|v| v.as_array())
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        for ss in ss_list {
            let scope = ss
                .get("scope")
                .or_else(|| ss.get("instrumentationLibrary"))
                .and_then(|sc| sc.get("name"))
                .and_then(|n| n.as_str())
                .unwrap_or("")
                .to_owned();
            let spans = ss
                .get("spans")
                .and_then(|v| v.as_array())
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            for sp in spans {
                let start_ns = json_u64(
                    sp.get("startTimeUnixNano")
                        .or_else(|| sp.get("start_time_unix_nano")),
                );
                let end_ns = json_u64(
                    sp.get("endTimeUnixNano")
                        .or_else(|| sp.get("end_time_unix_nano")),
                );
                let start_us = nanos_to_micros(start_ns);
                let end_us = nanos_to_micros(end_ns).max(start_us);
                let duration_ms = (end_ns.saturating_sub(start_ns) as f64) / 1_000_000.0;
                let attrs = sp
                    .get("attributes")
                    .and_then(|a| a.as_array())
                    .map(|a| JsonValue::Object(json_kvs_to_map(a)))
                    .unwrap_or_else(|| json!({}));
                let events = JsonValue::Array(
                    sp.get("events")
                        .and_then(|v| v.as_array())
                        .map(|list| {
                            list.iter()
                                .map(|ev| {
                                    let t = nanos_to_micros(json_u64(
                                        ev.get("timeUnixNano").or_else(|| ev.get("time_unix_nano")),
                                    ));
                                    let name =
                                        ev.get("name").and_then(|x| x.as_str()).unwrap_or("");
                                    let ev_attrs = ev
                                        .get("attributes")
                                        .and_then(|a| a.as_array())
                                        .map(|a| JsonValue::Object(json_kvs_to_map(a)))
                                        .unwrap_or_else(|| json!({}));
                                    json!({ "name": name, "time_us": t, "attributes": ev_attrs })
                                })
                                .collect()
                        })
                        .unwrap_or_default(),
                );
                let links = JsonValue::Array(
                    sp.get("links")
                        .and_then(|v| v.as_array())
                        .map(|list| {
                            list.iter()
                                .map(|lk| {
                                    let tid = json_id_to_hex(
                                        lk.get("traceId").or_else(|| lk.get("trace_id")),
                                        16,
                                    );
                                    let sid = json_id_to_hex(
                                        lk.get("spanId").or_else(|| lk.get("span_id")),
                                        8,
                                    );
                                    let l_attrs = lk
                                        .get("attributes")
                                        .and_then(|a| a.as_array())
                                        .map(|a| JsonValue::Object(json_kvs_to_map(a)))
                                        .unwrap_or_else(|| json!({}));
                                    json!({ "trace_id": tid, "span_id": sid, "attributes": l_attrs })
                                })
                                .collect()
                        })
                        .unwrap_or_default(),
                );
                let status_obj = sp.get("status");
                let status =
                    json_status_code_label(status_obj.and_then(|s| s.get("code"))).to_owned();
                let status_message = status_obj
                    .and_then(|s| s.get("message"))
                    .and_then(|m| m.as_str())
                    .unwrap_or("")
                    .to_owned();
                let trace_id = json_id_to_hex(sp.get("traceId").or_else(|| sp.get("trace_id")), 16);
                let span_id = json_id_to_hex(sp.get("spanId").or_else(|| sp.get("span_id")), 8);
                let parent_span_id = json_id_to_hex(
                    sp.get("parentSpanId").or_else(|| sp.get("parent_span_id")),
                    8,
                );
                if trace_id.is_empty() || span_id.is_empty() {
                    continue;
                }
                out.push(NormalizedSpan {
                    trace_id,
                    span_id,
                    parent_span_id,
                    service: service.clone(),
                    operation: sp
                        .get("name")
                        .and_then(|n| n.as_str())
                        .filter(|s| !s.is_empty())
                        .unwrap_or("unnamed")
                        .to_owned(),
                    kind: json_span_kind_label(sp.get("kind")).to_owned(),
                    start_time_us: start_us,
                    end_time_us: end_us,
                    duration_ms,
                    status,
                    status_message,
                    attributes: attrs,
                    events,
                    links,
                    resource: res_json.clone(),
                    scope: scope.clone(),
                });
            }
        }
    }
    Ok(out)
}

/// Converts protobuf `ExportMetricsServiceRequest` into normalized metrics rows.
pub fn normalize_proto_metrics(req: &ExportMetricsServiceRequest) -> Vec<NormalizedMetric> {
    let mut out = Vec::new();
    for rm in &req.resource_metrics {
        let res_map = rm
            .resource
            .as_ref()
            .map(|r| proto_kvs_to_map(&r.attributes))
            .unwrap_or_default();
        let service = service_from_resource(&res_map);
        let res_json = JsonValue::Object(res_map);
        for sm in &rm.scope_metrics {
            for metric in &sm.metrics {
                let mut push_number = |mtype: &str, dp: &proto::metrics::v1::NumberDataPoint| {
                    let value = match dp.value {
                        Some(proto::metrics::v1::number_data_point::Value::AsDouble(d)) => d,
                        Some(proto::metrics::v1::number_data_point::Value::AsInt(i)) => i as f64,
                        None => 0.0,
                    };
                    out.push(NormalizedMetric {
                        name: metric.name.clone(),
                        service: service.clone(),
                        metric_type: mtype.to_owned(),
                        unit: metric.unit.clone(),
                        description: metric.description.clone(),
                        ts_us: nanos_to_micros(dp.time_unix_nano),
                        value,
                        count: None,
                        sum: None,
                        min: None,
                        max: None,
                        buckets: JsonValue::Null,
                        quantiles: JsonValue::Null,
                        attributes: JsonValue::Object(proto_kvs_to_map(&dp.attributes)),
                        resource: res_json.clone(),
                    });
                };
                match &metric.data {
                    Some(MetricData::Gauge(g)) => {
                        for dp in &g.data_points {
                            push_number("gauge", dp);
                        }
                    }
                    Some(MetricData::Sum(s)) => {
                        for dp in &s.data_points {
                            push_number("sum", dp);
                        }
                    }
                    Some(MetricData::Histogram(h)) => {
                        for dp in &h.data_points {
                            let val = dp.sum.unwrap_or(dp.count as f64);
                            out.push(NormalizedMetric {
                                name: metric.name.clone(),
                                service: service.clone(),
                                metric_type: "histogram".to_owned(),
                                unit: metric.unit.clone(),
                                description: metric.description.clone(),
                                ts_us: nanos_to_micros(dp.time_unix_nano),
                                value: val,
                                count: Some(dp.count),
                                sum: dp.sum,
                                min: dp.min,
                                max: dp.max,
                                buckets: json!({
                                    "counts": dp.bucket_counts,
                                    "bounds": dp.explicit_bounds,
                                }),
                                quantiles: JsonValue::Null,
                                attributes: JsonValue::Object(proto_kvs_to_map(&dp.attributes)),
                                resource: res_json.clone(),
                            });
                        }
                    }
                    Some(MetricData::ExponentialHistogram(eh)) => {
                        for dp in &eh.data_points {
                            let val = dp.sum.unwrap_or(dp.count as f64);
                            out.push(NormalizedMetric {
                                name: metric.name.clone(),
                                service: service.clone(),
                                metric_type: "exponential_histogram".to_owned(),
                                unit: metric.unit.clone(),
                                description: metric.description.clone(),
                                ts_us: nanos_to_micros(dp.time_unix_nano),
                                value: val,
                                count: Some(dp.count),
                                sum: dp.sum,
                                min: dp.min,
                                max: dp.max,
                                buckets: json!({
                                    "scale": dp.scale,
                                    "zero_count": dp.zero_count,
                                }),
                                quantiles: JsonValue::Null,
                                attributes: JsonValue::Object(proto_kvs_to_map(&dp.attributes)),
                                resource: res_json.clone(),
                            });
                        }
                    }
                    Some(MetricData::Summary(s)) => {
                        for dp in &s.data_points {
                            let qs = JsonValue::Array(
                                dp.quantile_values
                                    .iter()
                                    .map(|qv| json!({ "quantile": qv.quantile, "value": qv.value }))
                                    .collect(),
                            );
                            out.push(NormalizedMetric {
                                name: metric.name.clone(),
                                service: service.clone(),
                                metric_type: "summary".to_owned(),
                                unit: metric.unit.clone(),
                                description: metric.description.clone(),
                                ts_us: nanos_to_micros(dp.time_unix_nano),
                                value: dp.sum,
                                count: Some(dp.count),
                                sum: Some(dp.sum),
                                min: None,
                                max: None,
                                buckets: JsonValue::Null,
                                quantiles: qs,
                                attributes: JsonValue::Object(proto_kvs_to_map(&dp.attributes)),
                                resource: res_json.clone(),
                            });
                        }
                    }
                    None => {}
                }
            }
        }
    }
    out
}

/// Parses an OTLP JSON metrics request into normalized metric rows.
pub fn parse_json_metrics(bytes: &[u8]) -> std::result::Result<Vec<NormalizedMetric>, String> {
    let root: JsonValue =
        serde_json::from_slice(bytes).map_err(|e| format!("invalid OTLP JSON metrics: {e}"))?;
    let rm_list = root
        .get("resourceMetrics")
        .or_else(|| root.get("resource_metrics"))
        .and_then(|v| v.as_array())
        .ok_or_else(|| "missing `resourceMetrics` array".to_owned())?;
    let mut out = Vec::new();
    for rm in rm_list {
        let res_attrs = rm
            .get("resource")
            .and_then(|r| r.get("attributes"))
            .and_then(|a| a.as_array())
            .map(|a| json_kvs_to_map(a))
            .unwrap_or_default();
        let service = service_from_resource(&res_attrs);
        let res_json = JsonValue::Object(res_attrs);
        let sm_list = rm
            .get("scopeMetrics")
            .or_else(|| rm.get("scope_metrics"))
            .or_else(|| rm.get("instrumentationLibraryMetrics"))
            .and_then(|v| v.as_array())
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        for sm in sm_list {
            let metrics = sm
                .get("metrics")
                .and_then(|v| v.as_array())
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            for m in metrics {
                let name = m
                    .get("name")
                    .and_then(|x| x.as_str())
                    .unwrap_or("")
                    .to_owned();
                if name.is_empty() {
                    continue;
                }
                let unit = m
                    .get("unit")
                    .and_then(|x| x.as_str())
                    .unwrap_or("")
                    .to_owned();
                let desc = m
                    .get("description")
                    .and_then(|x| x.as_str())
                    .unwrap_or("")
                    .to_owned();
                for (key, mtype) in [("gauge", "gauge"), ("sum", "sum")] {
                    if let Some(dps) = m
                        .get(key)
                        .and_then(|d| d.get("dataPoints").or_else(|| d.get("data_points")))
                        .and_then(|v| v.as_array())
                    {
                        for dp in dps {
                            let value = dp
                                .get("asDouble")
                                .or_else(|| dp.get("as_double"))
                                .and_then(|v| v.as_f64())
                                .or_else(|| {
                                    dp.get("asInt")
                                        .or_else(|| dp.get("as_int"))
                                        .map(|v| match v {
                                            JsonValue::Number(n) => n.as_f64().unwrap_or(0.0),
                                            JsonValue::String(s) => s.parse::<f64>().unwrap_or(0.0),
                                            _ => 0.0,
                                        })
                                })
                                .unwrap_or(0.0);
                            let ts_us = nanos_to_micros(json_u64(
                                dp.get("timeUnixNano").or_else(|| dp.get("time_unix_nano")),
                            ));
                            let attrs = dp
                                .get("attributes")
                                .and_then(|a| a.as_array())
                                .map(|a| JsonValue::Object(json_kvs_to_map(a)))
                                .unwrap_or_else(|| json!({}));
                            out.push(NormalizedMetric {
                                name: name.clone(),
                                service: service.clone(),
                                metric_type: mtype.to_owned(),
                                unit: unit.clone(),
                                description: desc.clone(),
                                ts_us,
                                value,
                                count: None,
                                sum: None,
                                min: None,
                                max: None,
                                buckets: JsonValue::Null,
                                quantiles: JsonValue::Null,
                                attributes: attrs,
                                resource: res_json.clone(),
                            });
                        }
                    }
                }
                if let Some(dps) = m
                    .get("histogram")
                    .and_then(|d| d.get("dataPoints").or_else(|| d.get("data_points")))
                    .and_then(|v| v.as_array())
                {
                    for dp in dps {
                        let count = json_u64(dp.get("count"));
                        let sum = dp.get("sum").and_then(|v| v.as_f64());
                        let min = dp.get("min").and_then(|v| v.as_f64());
                        let max = dp.get("max").and_then(|v| v.as_f64());
                        let ts_us = nanos_to_micros(json_u64(
                            dp.get("timeUnixNano").or_else(|| dp.get("time_unix_nano")),
                        ));
                        let attrs = dp
                            .get("attributes")
                            .and_then(|a| a.as_array())
                            .map(|a| JsonValue::Object(json_kvs_to_map(a)))
                            .unwrap_or_else(|| json!({}));
                        out.push(NormalizedMetric {
                            name: name.clone(),
                            service: service.clone(),
                            metric_type: "histogram".to_owned(),
                            unit: unit.clone(),
                            description: desc.clone(),
                            ts_us,
                            value: sum.unwrap_or(count as f64),
                            count: Some(count),
                            sum,
                            min,
                            max,
                            buckets: json!({
                                "counts": dp.get("bucketCounts").or_else(|| dp.get("bucket_counts")).cloned().unwrap_or(json!([])),
                                "bounds": dp.get("explicitBounds").or_else(|| dp.get("explicit_bounds")).cloned().unwrap_or(json!([])),
                            }),
                            quantiles: JsonValue::Null,
                            attributes: attrs,
                            resource: res_json.clone(),
                        });
                    }
                }
                if let Some(dps) = m
                    .get("summary")
                    .and_then(|d| d.get("dataPoints").or_else(|| d.get("data_points")))
                    .and_then(|v| v.as_array())
                {
                    for dp in dps {
                        let count = json_u64(dp.get("count"));
                        let sum = dp.get("sum").and_then(|v| v.as_f64()).unwrap_or(0.0);
                        let ts_us = nanos_to_micros(json_u64(
                            dp.get("timeUnixNano").or_else(|| dp.get("time_unix_nano")),
                        ));
                        let attrs = dp
                            .get("attributes")
                            .and_then(|a| a.as_array())
                            .map(|a| JsonValue::Object(json_kvs_to_map(a)))
                            .unwrap_or_else(|| json!({}));
                        out.push(NormalizedMetric {
                            name: name.clone(),
                            service: service.clone(),
                            metric_type: "summary".to_owned(),
                            unit: unit.clone(),
                            description: desc.clone(),
                            ts_us,
                            value: sum,
                            count: Some(count),
                            sum: Some(sum),
                            min: None,
                            max: None,
                            buckets: JsonValue::Null,
                            quantiles: dp
                                .get("quantileValues")
                                .or_else(|| dp.get("quantile_values"))
                                .cloned()
                                .unwrap_or(json!([])),
                            attributes: attrs,
                            resource: res_json.clone(),
                        });
                    }
                }
            }
        }
    }
    Ok(out)
}

fn proto_any_to_body_string(val: Option<&AnyValue>) -> String {
    let j = proto_any_to_json(val);
    match j {
        JsonValue::String(s) => s,
        JsonValue::Null => String::new(),
        other => other.to_string(),
    }
}

/// Converts protobuf `ExportLogsServiceRequest` into normalized log rows.
pub fn normalize_proto_logs(req: &ExportLogsServiceRequest) -> Vec<NormalizedLog> {
    let mut out = Vec::new();
    for rl in &req.resource_logs {
        let res_map = rl
            .resource
            .as_ref()
            .map(|r| proto_kvs_to_map(&r.attributes))
            .unwrap_or_default();
        let service = service_from_resource(&res_map);
        let res_json = JsonValue::Object(res_map);
        for sl in &rl.scope_logs {
            for rec in &sl.log_records {
                out.push(normalize_proto_log(rec, &service, &res_json));
            }
        }
    }
    out
}

fn normalize_proto_log(rec: &LogRecord, service: &str, resource: &JsonValue) -> NormalizedLog {
    let ts_us = nanos_to_micros(if rec.time_unix_nano > 0 {
        rec.time_unix_nano
    } else {
        rec.observed_time_unix_nano
    });
    let obs_us = nanos_to_micros(rec.observed_time_unix_nano);
    let sev_num = if rec.severity_number > 0 {
        rec.severity_number as u32
    } else {
        severity_word_to_num(&rec.severity_text.to_ascii_uppercase())
    };
    let severity = if !rec.severity_text.is_empty() {
        rec.severity_text.to_ascii_uppercase()
    } else {
        severity_from_num(sev_num).to_owned()
    };
    NormalizedLog {
        ts_us,
        observed_ts_us: obs_us,
        severity,
        severity_num: sev_num,
        service: service.to_owned(),
        trace_id: encode_hex(&rec.trace_id),
        span_id: encode_hex(&rec.span_id),
        event_name: rec.event_name.clone(),
        body: proto_any_to_body_string(rec.body.as_ref()),
        attributes: JsonValue::Object(proto_kvs_to_map(&rec.attributes)),
        resource: resource.clone(),
    }
}

/// Parses an OTLP JSON logs request into normalized log rows.
pub fn parse_json_logs(bytes: &[u8]) -> std::result::Result<Vec<NormalizedLog>, String> {
    let root: JsonValue =
        serde_json::from_slice(bytes).map_err(|e| format!("invalid OTLP JSON logs: {e}"))?;
    let rl_list = root
        .get("resourceLogs")
        .or_else(|| root.get("resource_logs"))
        .and_then(|v| v.as_array())
        .ok_or_else(|| "missing `resourceLogs` array".to_owned())?;
    let mut out = Vec::new();
    for rl in rl_list {
        let res_attrs = rl
            .get("resource")
            .and_then(|r| r.get("attributes"))
            .and_then(|a| a.as_array())
            .map(|a| json_kvs_to_map(a))
            .unwrap_or_default();
        let service = service_from_resource(&res_attrs);
        let res_json = JsonValue::Object(res_attrs);
        let sl_list = rl
            .get("scopeLogs")
            .or_else(|| rl.get("scope_logs"))
            .or_else(|| rl.get("instrumentationLibraryLogs"))
            .and_then(|v| v.as_array())
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        for sl in sl_list {
            let records = sl
                .get("logRecords")
                .or_else(|| sl.get("log_records"))
                .and_then(|v| v.as_array())
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            for rec in records {
                let raw_ts = json_u64(
                    rec.get("timeUnixNano")
                        .or_else(|| rec.get("time_unix_nano")),
                );
                let raw_obs = json_u64(
                    rec.get("observedTimeUnixNano")
                        .or_else(|| rec.get("observed_time_unix_nano")),
                );
                let ts_us = nanos_to_micros(if raw_ts > 0 { raw_ts } else { raw_obs });
                let observed_ts_us = nanos_to_micros(raw_obs);
                let sev_text = rec
                    .get("severityText")
                    .or_else(|| rec.get("severity_text"))
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                let sev_num = parse_severity_num(
                    rec.get("severityNumber")
                        .or_else(|| rec.get("severity_number")),
                    sev_text,
                );
                let severity = if !sev_text.is_empty() {
                    sev_text.to_ascii_uppercase()
                } else {
                    severity_from_num(sev_num).to_owned()
                };
                let body_val = json_any_to_plain(rec.get("body"));
                let body = match body_val {
                    JsonValue::String(s) => s,
                    JsonValue::Null => String::new(),
                    other => other.to_string(),
                };
                let attrs = rec
                    .get("attributes")
                    .and_then(|a| a.as_array())
                    .map(|a| JsonValue::Object(json_kvs_to_map(a)))
                    .unwrap_or_else(|| json!({}));
                out.push(NormalizedLog {
                    ts_us,
                    observed_ts_us,
                    severity,
                    severity_num: sev_num,
                    service: service.clone(),
                    trace_id: json_id_to_hex(
                        rec.get("traceId").or_else(|| rec.get("trace_id")),
                        16,
                    ),
                    span_id: json_id_to_hex(rec.get("spanId").or_else(|| rec.get("span_id")), 8),
                    event_name: rec
                        .get("eventName")
                        .or_else(|| rec.get("event_name"))
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_owned(),
                    body,
                    attributes: attrs,
                    resource: res_json.clone(),
                });
            }
        }
    }
    Ok(out)
}

/// Decodes OTLP traces request from HTTP payload bytes.
pub fn decode_trace_request(
    bytes: &[u8],
    format: OtlpFormat,
) -> std::result::Result<Vec<NormalizedSpan>, String> {
    match format {
        OtlpFormat::Protobuf => {
            let req = ExportTraceServiceRequest::decode(bytes)
                .map_err(|e| format!("invalid OTLP protobuf traces: {e}"))?;
            Ok(normalize_proto_traces(&req))
        }
        OtlpFormat::Json => parse_json_traces(bytes),
    }
}

/// Decodes OTLP metrics request from HTTP payload bytes.
pub fn decode_metric_request(
    bytes: &[u8],
    format: OtlpFormat,
) -> std::result::Result<Vec<NormalizedMetric>, String> {
    match format {
        OtlpFormat::Protobuf => {
            let req = ExportMetricsServiceRequest::decode(bytes)
                .map_err(|e| format!("invalid OTLP protobuf metrics: {e}"))?;
            Ok(normalize_proto_metrics(&req))
        }
        OtlpFormat::Json => parse_json_metrics(bytes),
    }
}

/// Decodes OTLP logs request from HTTP payload bytes.
pub fn decode_log_request(
    bytes: &[u8],
    format: OtlpFormat,
) -> std::result::Result<Vec<NormalizedLog>, String> {
    match format {
        OtlpFormat::Protobuf => {
            let req = ExportLogsServiceRequest::decode(bytes)
                .map_err(|e| format!("invalid OTLP protobuf logs: {e}"))?;
            Ok(normalize_proto_logs(&req))
        }
        OtlpFormat::Json => parse_json_logs(bytes),
    }
}

/// Summary returned after ingesting OTLP traces/metrics/logs.
#[derive(Debug, Clone, Serialize)]
pub struct IngestOutcome {
    pub accepted: usize,
    pub dropped_by_sampling: usize,
    pub edges_updated: usize,
    pub errors_grouped: usize,
}

fn txt(s: &str) -> Value {
    Value::Text(Arc::from(s))
}

fn opt_txt(s: &str) -> Value {
    if s.is_empty() { Value::Null } else { txt(s) }
}

/// Ingests normalized spans: runs tail-based sampling, writes spans into `otel_traces`,
/// extracts service dependency edges into `otel_service_edges`, and groups errors into
/// `otel_error_groups`.
pub fn ingest_spans(
    database: &Database,
    session: &Session,
    sampler: &TailSampler,
    spans: Vec<NormalizedSpan>,
) -> SpydResult<IngestOutcome> {
    ensure_observability_schema(database, session)?;
    let (kept, dropped) = sampler.filter_spans(spans);
    if kept.is_empty() {
        return Ok(IngestOutcome {
            accepted: 0,
            dropped_by_sampling: dropped,
            edges_updated: 0,
            errors_grouped: 0,
        });
    }

    // Build span_id -> service index from this batch for service-edge resolution.
    let mut span_to_service: HashMap<String, String> = HashMap::with_capacity(kept.len());
    for s in &kept {
        span_to_service.insert(s.span_id.clone(), s.service.clone());
    }

    const INSERT_SPAN_SQL: &str = "otel_traces | insert {
        trace_id: $1, span_id: $2, parent_span_id: $3, service: $4, operation: $5,
        kind: $6, start_time_us: $7, end_time_us: $8, duration_ms: $9, status: $10,
        status_message: $11, attributes: $12, events: $13, links: $14, resource: $15, scope: $16
    }";

    for s in &kept {
        let params = [
            txt(&s.trace_id),
            txt(&s.span_id),
            opt_txt(&s.parent_span_id),
            txt(&s.service),
            txt(&s.operation),
            txt(&s.kind),
            Value::I64(s.start_time_us),
            Value::I64(s.end_time_us),
            Value::F64(s.duration_ms),
            txt(&s.status),
            opt_txt(&s.status_message),
            Value::Json(s.attributes.clone()),
            Value::Json(s.events.clone()),
            Value::Json(s.links.clone()),
            Value::Json(s.resource.clone()),
            opt_txt(&s.scope),
        ];
        database.execute_with_as(session, INSERT_SPAN_SQL, &params)?;
    }

    let edges_updated =
        extract_and_upsert_service_edges(database, session, &kept, &mut span_to_service)?;
    let errors_grouped = extract_and_group_span_errors(database, session, &kept)?;

    Ok(IngestOutcome {
        accepted: kept.len(),
        dropped_by_sampling: dropped,
        edges_updated,
        errors_grouped,
    })
}

/// Resolves parent->child and peer service dependencies across a batch of spans.
fn extract_and_upsert_service_edges(
    database: &Database,
    session: &Session,
    spans: &[NormalizedSpan],
    span_to_service: &mut HashMap<String, String>,
) -> SpydResult<usize> {
    struct EdgeAgg {
        source: String,
        target: String,
        kind: String,
        calls: u64,
        errors: u64,
        total_ms: f64,
        max_ms: f64,
        last_seen_us: i64,
    }
    let mut edges: BTreeMap<String, EdgeAgg> = BTreeMap::new();

    for s in spans {
        if !s.parent_span_id.is_empty() {
            if !span_to_service.contains_key(&s.parent_span_id) {
                let res = database.execute_with_as(
                    session,
                    "otel_traces | where span_id == $1 | pick service | take 1",
                    &[txt(&s.parent_span_id)],
                )?;
                if let Some(svc) = res.rows.first().and_then(|r| value_str(r.first())) {
                    span_to_service.insert(s.parent_span_id.clone(), svc);
                }
            }
            if let Some(parent_svc) = span_to_service.get(&s.parent_span_id)
                && parent_svc != &s.service
            {
                let key = format!("{parent_svc}->{}|service", s.service);
                let entry = edges.entry(key).or_insert(EdgeAgg {
                    source: parent_svc.clone(),
                    target: s.service.clone(),
                    kind: "service".to_owned(),
                    calls: 0,
                    errors: 0,
                    total_ms: 0.0,
                    max_ms: 0.0,
                    last_seen_us: s.end_time_us,
                });
                entry.calls += 1;
                if s.status == "ERROR" {
                    entry.errors += 1;
                }
                entry.total_ms += s.duration_ms;
                if s.duration_ms > entry.max_ms {
                    entry.max_ms = s.duration_ms;
                }
                entry.last_seen_us = entry.last_seen_us.max(s.end_time_us);
            }
        }
        if (s.kind == "CLIENT" || s.kind == "PRODUCER")
            && let Some((peer, kind)) = infer_peer_target(&s.attributes)
            && peer != s.service
        {
            let key = format!("{}->{peer}|{kind}", s.service);
            let entry = edges.entry(key).or_insert(EdgeAgg {
                source: s.service.clone(),
                target: peer,
                kind: kind.to_owned(),
                calls: 0,
                errors: 0,
                total_ms: 0.0,
                max_ms: 0.0,
                last_seen_us: s.end_time_us,
            });
            entry.calls += 1;
            if s.status == "ERROR" {
                entry.errors += 1;
            }
            entry.total_ms += s.duration_ms;
            if s.duration_ms > entry.max_ms {
                entry.max_ms = s.duration_ms;
            }
            entry.last_seen_us = entry.last_seen_us.max(s.end_time_us);
        }
    }

    let count = edges.len();
    for (edge_key, agg) in edges {
        let existing = database.execute_with_as(
            session,
            "otel_service_edges | where edge_key == $1 | pick calls, errors, total_duration_ms, max_duration_ms, last_seen_us | take 1",
            &[txt(&edge_key)],
        )?;
        if let Some(row) = existing.rows.first() {
            let calls = value_u64(row.first()) + agg.calls;
            let errors = value_u64(row.get(1)) + agg.errors;
            let total_ms = value_f64(row.get(2)) + agg.total_ms;
            let max_ms = value_f64(row.get(3)).max(agg.max_ms);
            let last_seen = value_i64(row.get(4)).max(agg.last_seen_us);
            database.execute_with_as(
                session,
                "otel_service_edges | where edge_key == $1 | set { calls: $2, errors: $3, total_duration_ms: $4, max_duration_ms: $5, last_seen_us: $6 }",
                &[
                    txt(&edge_key),
                    Value::U64(calls),
                    Value::U64(errors),
                    Value::F64(total_ms),
                    Value::F64(max_ms),
                    Value::I64(last_seen),
                ],
            )?;
        } else {
            database.execute_with_as(
                session,
                "otel_service_edges | insert { edge_key: $1, source_service: $2, target_service: $3, edge_kind: $4, calls: $5, errors: $6, total_duration_ms: $7, max_duration_ms: $8, last_seen_us: $9 }",
                &[
                    txt(&edge_key),
                    txt(&agg.source),
                    txt(&agg.target),
                    txt(&agg.kind),
                    Value::U64(agg.calls),
                    Value::U64(agg.errors),
                    Value::F64(agg.total_ms),
                    Value::F64(agg.max_ms),
                    Value::I64(agg.last_seen_us),
                ],
            )?;
        }
    }
    Ok(count)
}

fn infer_peer_target(attrs: &JsonValue) -> Option<(String, &'static str)> {
    let obj = attrs.as_object()?;
    if let Some(db) = obj
        .get("db.system")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
    {
        return Some((db.to_owned(), "db"));
    }
    if let Some(peer) = obj
        .get("peer.service")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
    {
        return Some((peer.to_owned(), "service"));
    }
    if let Some(msg) = obj
        .get("messaging.system")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
    {
        return Some((msg.to_owned(), "messaging"));
    }
    if let Some(host) = obj
        .get("server.address")
        .or_else(|| obj.get("net.peer.name"))
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
    {
        return Some((host.to_owned(), "external"));
    }
    None
}

/// Normalizes volatile runtime tokens (hex addresses, UUIDs, numbers) so repeated stack traces
/// or messages hash cleanly into stable error-group fingerprints.
pub fn normalize_error_signature(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let chars: Vec<char> = input.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        // Hex address like 0x7fff1234
        if chars[i] == '0'
            && i + 2 < chars.len()
            && (chars[i + 1] == 'x' || chars[i + 1] == 'X')
            && chars[i + 2].is_ascii_hexdigit()
        {
            out.push_str("0x?");
            i += 2;
            while i < chars.len() && chars[i].is_ascii_hexdigit() {
                i += 1;
            }
            continue;
        }
        // Digit runs of length >= 2 (line numbers, ports, IDs)
        if chars[i].is_ascii_digit() {
            let start = i;
            while i < chars.len() && chars[i].is_ascii_digit() {
                i += 1;
            }
            if i - start >= 2 {
                out.push_str("<n>");
            } else {
                out.push(chars[start]);
            }
            continue;
        }
        out.push(chars[i]);
        i += 1;
    }
    out
}

pub fn compute_error_fingerprint(
    service: &str,
    error_type: &str,
    message: &str,
    stacktrace: &str,
) -> String {
    let top_frame = stacktrace
        .lines()
        .find(|line| !line.trim().is_empty())
        .unwrap_or("");
    let norm_msg = normalize_error_signature(message);
    let norm_frame = normalize_error_signature(top_frame);
    let mut hasher = Sha256::new();
    hasher.update(service.as_bytes());
    hasher.update(b"\0");
    hasher.update(error_type.as_bytes());
    hasher.update(b"\0");
    hasher.update(norm_msg.as_bytes());
    hasher.update(b"\0");
    hasher.update(norm_frame.as_bytes());
    let digest = hasher.finalize();
    encode_hex(&digest[..16])
}

pub struct ErrorGroupEvent<'a> {
    pub service: &'a str,
    pub error_type: &'a str,
    pub message: &'a str,
    pub stacktrace: &'a str,
    pub ts_us: i64,
    pub trace_id: &'a str,
    pub span_id: &'a str,
}

pub fn upsert_error_group(
    database: &Database,
    session: &Session,
    event: ErrorGroupEvent<'_>,
) -> SpydResult<()> {
    let fingerprint = compute_error_fingerprint(
        event.service,
        event.error_type,
        event.message,
        event.stacktrace,
    );
    let existing = database.execute_with_as(
        session,
        "otel_error_groups | where fingerprint == $1 | pick occurrences, first_seen_us, last_seen_us | take 1",
        &[txt(&fingerprint)],
    )?;
    if let Some(row) = existing.rows.first() {
        let occ = value_u64(row.first()) + 1;
        let first = value_i64(row.get(1)).min(event.ts_us);
        let last = value_i64(row.get(2)).max(event.ts_us);
        database.execute_with_as(
            session,
            "otel_error_groups | where fingerprint == $1 | set { occurrences: $2, first_seen_us: $3, last_seen_us: $4, message: $5, stacktrace: $6, sample_trace_id: $7, sample_span_id: $8 }",
            &[
                txt(&fingerprint),
                Value::U64(occ),
                Value::I64(first),
                Value::I64(last),
                txt(event.message),
                opt_txt(event.stacktrace),
                opt_txt(event.trace_id),
                opt_txt(event.span_id),
            ],
        )?;
    } else {
        database.execute_with_as(
            session,
            "otel_error_groups | insert { fingerprint: $1, service: $2, error_type: $3, message: $4, stacktrace: $5, occurrences: $6, first_seen_us: $7, last_seen_us: $8, sample_trace_id: $9, sample_span_id: $10, status: $11 }",
            &[
                txt(&fingerprint),
                txt(event.service),
                txt(event.error_type),
                txt(event.message),
                opt_txt(event.stacktrace),
                Value::U64(1),
                Value::I64(event.ts_us),
                Value::I64(event.ts_us),
                opt_txt(event.trace_id),
                opt_txt(event.span_id),
                txt("open"),
            ],
        )?;
    }
    Ok(())
}

fn extract_and_group_span_errors(
    database: &Database,
    session: &Session,
    spans: &[NormalizedSpan],
) -> SpydResult<usize> {
    let mut grouped = 0usize;
    for s in spans {
        let mut saw_exception_event = false;
        if let Some(events) = s.events.as_array() {
            for ev in events {
                let name = ev.get("name").and_then(|v| v.as_str()).unwrap_or("");
                if name == "exception" {
                    saw_exception_event = true;
                    let attrs = ev.get("attributes").and_then(|v| v.as_object());
                    let err_type = attrs
                        .and_then(|a| a.get("exception.type"))
                        .and_then(|v| v.as_str())
                        .unwrap_or("Exception");
                    let message = attrs
                        .and_then(|a| a.get("exception.message"))
                        .and_then(|v| v.as_str())
                        .unwrap_or(&s.status_message);
                    let stack = attrs
                        .and_then(|a| a.get("exception.stacktrace"))
                        .and_then(|v| v.as_str())
                        .unwrap_or("");
                    upsert_error_group(
                        database,
                        session,
                        ErrorGroupEvent {
                            service: &s.service,
                            error_type: err_type,
                            message: if message.is_empty() {
                                &s.operation
                            } else {
                                message
                            },
                            stacktrace: stack,
                            ts_us: s.start_time_us,
                            trace_id: &s.trace_id,
                            span_id: &s.span_id,
                        },
                    )?;
                    grouped += 1;
                }
            }
        }
        if !saw_exception_event && s.status == "ERROR" {
            let msg = if s.status_message.is_empty() {
                format!("Span {} failed", s.operation)
            } else {
                s.status_message.clone()
            };
            upsert_error_group(
                database,
                session,
                ErrorGroupEvent {
                    service: &s.service,
                    error_type: "SpanError",
                    message: &msg,
                    stacktrace: "",
                    ts_us: s.start_time_us,
                    trace_id: &s.trace_id,
                    span_id: &s.span_id,
                },
            )?;
            grouped += 1;
        }
    }
    Ok(grouped)
}

/// Inserts normalized metrics into `otel_metrics`.
pub fn ingest_metrics(
    database: &Database,
    session: &Session,
    metrics: Vec<NormalizedMetric>,
) -> SpydResult<usize> {
    ensure_observability_schema(database, session)?;
    const SQL: &str = "otel_metrics | insert {
        name: $1, service: $2, metric_type: $3, unit: $4, description: $5, ts_us: $6,
        value: $7, count: $8, sum: $9, min: $10, max: $11, buckets: $12, quantiles: $13,
        attributes: $14, resource: $15
    }";
    for m in &metrics {
        let params = [
            txt(&m.name),
            txt(&m.service),
            txt(&m.metric_type),
            opt_txt(&m.unit),
            opt_txt(&m.description),
            Value::I64(m.ts_us),
            Value::F64(m.value),
            m.count.map(Value::U64).unwrap_or(Value::Null),
            m.sum.map(Value::F64).unwrap_or(Value::Null),
            m.min.map(Value::F64).unwrap_or(Value::Null),
            m.max.map(Value::F64).unwrap_or(Value::Null),
            Value::Json(m.buckets.clone()),
            Value::Json(m.quantiles.clone()),
            Value::Json(m.attributes.clone()),
            Value::Json(m.resource.clone()),
        ];
        database.execute_with_as(session, SQL, &params)?;
    }
    Ok(metrics.len())
}

/// Inserts normalized logs into `otel_logs` and auto-groups ERROR/FATAL records.
pub fn ingest_logs(
    database: &Database,
    session: &Session,
    logs: Vec<NormalizedLog>,
) -> SpydResult<(usize, usize)> {
    ensure_observability_schema(database, session)?;
    const SQL: &str = "otel_logs | insert {
        ts_us: $1, observed_ts_us: $2, severity: $3, severity_num: $4, service: $5,
        trace_id: $6, span_id: $7, event_name: $8, body: $9, attributes: $10, resource: $11
    }";
    let mut errors_grouped = 0usize;
    for l in &logs {
        let params = [
            Value::I64(l.ts_us),
            Value::I64(l.observed_ts_us),
            txt(&l.severity),
            Value::U32(l.severity_num),
            txt(&l.service),
            opt_txt(&l.trace_id),
            opt_txt(&l.span_id),
            opt_txt(&l.event_name),
            txt(&l.body),
            Value::Json(l.attributes.clone()),
            Value::Json(l.resource.clone()),
        ];
        database.execute_with_as(session, SQL, &params)?;
        if l.severity_num >= 17 || l.severity == "ERROR" || l.severity == "FATAL" {
            let err_type = l
                .attributes
                .get("exception.type")
                .and_then(|v| v.as_str())
                .unwrap_or("LogError");
            let stack = l
                .attributes
                .get("exception.stacktrace")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            upsert_error_group(
                database,
                session,
                ErrorGroupEvent {
                    service: &l.service,
                    error_type: err_type,
                    message: &l.body,
                    stacktrace: stack,
                    ts_us: l.ts_us,
                    trace_id: &l.trace_id,
                    span_id: &l.span_id,
                },
            )?;
            errors_grouped += 1;
        }
    }
    Ok((logs.len(), errors_grouped))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProfileSampleInput {
    pub stack: Vec<String>,
    pub value: u64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProfileIngestInput {
    pub service: String,
    #[serde(default)]
    pub trace_id: Option<String>,
    #[serde(default)]
    pub span_id: Option<String>,
    #[serde(default = "default_profile_type")]
    pub profile_type: String,
    #[serde(default)]
    pub ts_us: Option<i64>,
    #[serde(default = "default_profile_duration")]
    pub duration_ms: u64,
    #[serde(default = "default_profile_unit")]
    pub unit: String,
    pub samples: Vec<ProfileSampleInput>,
}

fn default_profile_type() -> String {
    "cpu".to_owned()
}
fn default_profile_duration() -> u64 {
    10_000
}
fn default_profile_unit() -> String {
    "samples".to_owned()
}

pub fn ingest_profile(
    database: &Database,
    session: &Session,
    input: ProfileIngestInput,
) -> SpydResult<u64> {
    if input.service.trim().is_empty() || input.samples.is_empty() {
        return Err(SpydError::InvalidArgument(
            "profile requires non-empty `service` and `samples`".to_owned(),
        ));
    }
    ensure_observability_schema(database, session)?;
    let ts_us = input
        .ts_us
        .unwrap_or_else(|| chrono::Utc::now().timestamp_micros());
    let total_value: u64 = input.samples.iter().map(|s| s.value).sum();
    let samples_json = JsonValue::Array(
        input
            .samples
            .into_iter()
            .map(|s| json!({ "stack": s.stack, "value": s.value }))
            .collect(),
    );
    database.execute_with_as(
        session,
        "otel_profiles | insert { service: $1, trace_id: $2, span_id: $3, profile_type: $4, ts_us: $5, duration_ms: $6, unit: $7, total_value: $8, samples: $9 }",
        &[
            txt(input.service.trim()),
            opt_txt(input.trace_id.as_deref().unwrap_or("")),
            opt_txt(input.span_id.as_deref().unwrap_or("")),
            txt(&input.profile_type),
            Value::I64(ts_us),
            Value::U64(input.duration_ms),
            txt(&input.unit),
            Value::U64(total_value),
            Value::Json(samples_json),
        ],
    )?;
    Ok(total_value)
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RumBeaconInput {
    pub service: String,
    pub session_id: String,
    pub page_url: String,
    #[serde(default)]
    pub trace_id: Option<String>,
    #[serde(default)]
    pub ts_us: Option<i64>,
    #[serde(default)]
    pub lcp_ms: Option<f64>,
    #[serde(default)]
    pub inp_ms: Option<f64>,
    #[serde(default)]
    pub cls: Option<f64>,
    #[serde(default)]
    pub fcp_ms: Option<f64>,
    #[serde(default)]
    pub ttfb_ms: Option<f64>,
    #[serde(default)]
    pub user_agent: Option<String>,
    #[serde(default)]
    pub country: Option<String>,
    #[serde(default)]
    pub error_message: Option<String>,
    #[serde(default)]
    pub error_stack: Option<String>,
}

pub fn ingest_rum(database: &Database, session: &Session, input: RumBeaconInput) -> SpydResult<()> {
    if input.service.trim().is_empty() || input.session_id.trim().is_empty() {
        return Err(SpydError::InvalidArgument(
            "RUM beacon requires `service` and `session_id`".to_owned(),
        ));
    }
    ensure_observability_schema(database, session)?;
    let ts_us = input
        .ts_us
        .unwrap_or_else(|| chrono::Utc::now().timestamp_micros());
    database.execute_with_as(
        session,
        "otel_rum | insert { service: $1, session_id: $2, page_url: $3, trace_id: $4, ts_us: $5, lcp_ms: $6, inp_ms: $7, cls: $8, fcp_ms: $9, ttfb_ms: $10, user_agent: $11, country: $12, error_message: $13, error_stack: $14 }",
        &[
            txt(input.service.trim()),
            txt(input.session_id.trim()),
            txt(input.page_url.trim()),
            opt_txt(input.trace_id.as_deref().unwrap_or("")),
            Value::I64(ts_us),
            input.lcp_ms.map(Value::F64).unwrap_or(Value::Null),
            input.inp_ms.map(Value::F64).unwrap_or(Value::Null),
            input.cls.map(Value::F64).unwrap_or(Value::Null),
            input.fcp_ms.map(Value::F64).unwrap_or(Value::Null),
            input.ttfb_ms.map(Value::F64).unwrap_or(Value::Null),
            opt_txt(input.user_agent.as_deref().unwrap_or("")),
            opt_txt(input.country.as_deref().unwrap_or("")),
            opt_txt(input.error_message.as_deref().unwrap_or("")),
            opt_txt(input.error_stack.as_deref().unwrap_or("")),
        ],
    )?;
    if let Some(msg) = input
        .error_message
        .as_deref()
        .filter(|s| !s.trim().is_empty())
    {
        upsert_error_group(
            database,
            session,
            ErrorGroupEvent {
                service: input.service.trim(),
                error_type: "FrontendError",
                message: msg,
                stacktrace: input.error_stack.as_deref().unwrap_or(""),
                ts_us,
                trace_id: input.trace_id.as_deref().unwrap_or(""),
                span_id: "",
            },
        )?;
    }
    Ok(())
}

/// Generates gRPC `TraceServiceResponse` from `IngestOutcome`.
pub fn grpc_trace_response(outcome: IngestOutcome) -> ExportTraceServiceResponse {
    ExportTraceServiceResponse {
        partial_success: Some(ExportTracePartialSuccess {
            rejected_spans: outcome.dropped_by_sampling as i64,
            error_message: if outcome.dropped_by_sampling > 0 {
                "tail-based sampling filtered non-error fast traces".to_owned()
            } else {
                String::new()
            },
        }),
    }
}

pub fn grpc_metrics_response(rejected: i64) -> ExportMetricsServiceResponse {
    ExportMetricsServiceResponse {
        partial_success: Some(ExportMetricsPartialSuccess {
            rejected_data_points: rejected,
            error_message: String::new(),
        }),
    }
}

pub fn grpc_logs_response(rejected: i64) -> ExportLogsServiceResponse {
    ExportLogsServiceResponse {
        partial_success: Some(ExportLogsPartialSuccess {
            rejected_log_records: rejected,
            error_message: String::new(),
        }),
    }
}

pub fn value_str(v: Option<&Value>) -> Option<String> {
    match v {
        Some(Value::Text(s) | Value::String(s)) if !s.is_empty() => Some(s.to_string()),
        _ => None,
    }
}

pub fn value_u64(v: Option<&Value>) -> u64 {
    match v {
        Some(Value::U64(n)) => *n,
        Some(Value::U32(n)) => u64::from(*n),
        Some(Value::U16(n)) => u64::from(*n),
        Some(Value::I64(n)) => (*n).max(0) as u64,
        _ => 0,
    }
}

pub fn value_i64(v: Option<&Value>) -> i64 {
    match v {
        Some(Value::I64(n)) => *n,
        Some(Value::U64(n)) => (*n).min(i64::MAX as u64) as i64,
        _ => 0,
    }
}

pub fn value_f64(v: Option<&Value>) -> f64 {
    match v {
        Some(Value::F64(f)) => *f,
        Some(Value::F32(f)) => f64::from(*f),
        Some(Value::I64(i)) => *i as f64,
        Some(Value::U64(u)) => *u as f64,
        _ => 0.0,
    }
}
