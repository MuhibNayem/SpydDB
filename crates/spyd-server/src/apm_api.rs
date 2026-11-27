//! Authenticated HTTP handlers for native OTLP telemetry ingestion and APM
//! analytics (services, trace waterfalls, service maps, error groups,
//! profiling flame graphs, RUM Web Vitals, synthetics, and tail sampling).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::{Value as JsonValue, json};
use spyd_core::types::datum::Value;
use spyd_query::security::Session;
use spyd_query::{Database, QueryResult};

use crate::http::{HttpContext, HttpRequest, HttpResponse, error_response, is_json, query_error};
use crate::identity::httpclient::query_pairs;
use crate::otlp_ingest::{
    OtlpFormat, ProfileIngestInput, RumBeaconInput, TailSamplingPolicy, decode_log_request,
    decode_metric_request, decode_trace_request, decompress_gzip_bounded, detect_otlp_format,
    ensure_observability_schema, ingest_logs, ingest_metrics, ingest_profile, ingest_rum,
    ingest_spans, value_f64, value_i64, value_str, value_u64,
};
use crate::synthetics::{
    CreateSyntheticInput, create_monitor, delete_monitor, list_monitors, list_runs, run_monitors,
};

const MAX_OTLP_UNCOMPRESSED_BYTES: usize = 64 * 1024 * 1024;

pub(crate) fn datum_to_json(value: &Value) -> JsonValue {
    match value {
        Value::Null => JsonValue::Null,
        Value::Bool(b) => JsonValue::Bool(*b),
        Value::U8(n) => json!(*n),
        Value::U16(n) => json!(*n),
        Value::U32(n) => json!(*n),
        Value::U64(n) => json!(*n),
        Value::I8(n) => json!(*n),
        Value::I16(n) => json!(*n),
        Value::I32(n) => json!(*n),
        Value::I64(n) => json!(*n),
        Value::F32(f) => json!(*f),
        Value::F64(f) => json!(*f),
        Value::Text(s) | Value::String(s) => JsonValue::String(s.to_string()),
        Value::Timestamp(us) => json!(*us),
        Value::Json(j) => j.clone(),
        other => JsonValue::String(other.to_string()),
    }
}

pub(crate) fn rows_to_objects(res: &QueryResult) -> Vec<serde_json::Map<String, JsonValue>> {
    res.rows
        .iter()
        .map(|row| {
            let mut obj = serde_json::Map::with_capacity(res.columns.len());
            for (idx, col) in res.columns.iter().enumerate() {
                let val = row.get(idx).map(datum_to_json).unwrap_or(JsonValue::Null);
                obj.insert(col.name.clone(), val);
            }
            obj
        })
        .collect()
}

fn txt(s: &str) -> Value {
    Value::Text(Arc::from(s))
}

fn decode_otlp_body<'a>(
    request: &'a HttpRequest,
    request_id: &str,
) -> std::result::Result<(OtlpFormat, std::borrow::Cow<'a, [u8]>), HttpResponse> {
    let format = detect_otlp_format(request.header("content-type")).map_err(|msg| {
        error_response(415, "unsupported_media_type", &msg, Some(request_id), None)
    })?;
    let is_gzip = request
        .header("content-encoding")
        .is_some_and(|v| v.to_ascii_lowercase().contains("gzip"));
    if is_gzip {
        let decompressed = decompress_gzip_bounded(&request.body, MAX_OTLP_UNCOMPRESSED_BYTES)
            .map_err(|(status, msg)| {
                let code = if status == 413 {
                    "payload_too_large"
                } else {
                    "invalid_gzip"
                };
                error_response(status, code, &msg, Some(request_id), None)
            })?;
        Ok((format, std::borrow::Cow::Owned(decompressed)))
    } else {
        Ok((format, std::borrow::Cow::Borrowed(&request.body)))
    }
}

pub(crate) fn otlp_traces(
    request: &HttpRequest,
    session: &Session,
    database: &Arc<Database>,
    context: &HttpContext,
    request_id: &str,
) -> HttpResponse {
    let (format, bytes) = match decode_otlp_body(request, request_id) {
        Ok(ok) => ok,
        Err(resp) => return resp,
    };
    let spans = match decode_trace_request(&bytes, format) {
        Ok(s) => s,
        Err(msg) => {
            return error_response(400, "invalid_otlp_payload", &msg, Some(request_id), None);
        }
    };
    match ingest_spans(database, session, &context.otlp_sampler, spans) {
        Ok(outcome) => HttpResponse::json_value(
            200,
            &json!({
                "accepted": outcome.accepted,
                "dropped_by_sampling": outcome.dropped_by_sampling,
                "edges_updated": outcome.edges_updated,
                "errors_grouped": outcome.errors_grouped,
                "partialSuccess": { "rejectedSpans": outcome.dropped_by_sampling }
            }),
        ),
        Err(err) => query_error(&err, request_id, None),
    }
}

pub(crate) fn otlp_metrics(
    request: &HttpRequest,
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    let (format, bytes) = match decode_otlp_body(request, request_id) {
        Ok(ok) => ok,
        Err(resp) => return resp,
    };
    let metrics = match decode_metric_request(&bytes, format) {
        Ok(m) => m,
        Err(msg) => {
            return error_response(400, "invalid_otlp_payload", &msg, Some(request_id), None);
        }
    };
    match ingest_metrics(database, session, metrics) {
        Ok(accepted) => HttpResponse::json_value(
            200,
            &json!({
                "accepted": accepted,
                "partialSuccess": { "rejectedDataPoints": 0 }
            }),
        ),
        Err(err) => query_error(&err, request_id, None),
    }
}

pub(crate) fn otlp_logs(
    request: &HttpRequest,
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    let (format, bytes) = match decode_otlp_body(request, request_id) {
        Ok(ok) => ok,
        Err(resp) => return resp,
    };
    let logs = match decode_log_request(&bytes, format) {
        Ok(l) => l,
        Err(msg) => {
            return error_response(400, "invalid_otlp_payload", &msg, Some(request_id), None);
        }
    };
    match ingest_logs(database, session, logs) {
        Ok((accepted, errors_grouped)) => HttpResponse::json_value(
            200,
            &json!({
                "accepted": accepted,
                "errors_grouped": errors_grouped,
                "partialSuccess": { "rejectedLogRecords": 0 }
            }),
        ),
        Err(err) => query_error(&err, request_id, None),
    }
}

pub(crate) fn apm_bootstrap(
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    match ensure_observability_schema(database, session) {
        Ok(()) => HttpResponse::json_value(200, &json!({ "ok": true })),
        Err(err) => query_error(&err, request_id, None),
    }
}

pub(crate) fn apm_ingest_profile(
    request: &HttpRequest,
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if !is_json(request.header("content-type")) {
        return error_response(
            415,
            "unsupported_media_type",
            "the body must be application/json",
            Some(request_id),
            None,
        );
    }
    let input: ProfileIngestInput = match serde_json::from_slice(&request.body) {
        Ok(v) => v,
        Err(e) => {
            return error_response(
                400,
                "invalid_json",
                &format!("invalid profile payload: {e}"),
                Some(request_id),
                None,
            );
        }
    };
    match ingest_profile(database, session, input) {
        Ok(total_value) => {
            HttpResponse::json_value(200, &json!({ "ok": true, "total_value": total_value }))
        }
        Err(err) => query_error(&err, request_id, None),
    }
}

pub(crate) fn apm_ingest_rum(
    request: &HttpRequest,
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if !is_json(request.header("content-type")) {
        return error_response(
            415,
            "unsupported_media_type",
            "the body must be application/json",
            Some(request_id),
            None,
        );
    }
    let input: RumBeaconInput = match serde_json::from_slice(&request.body) {
        Ok(v) => v,
        Err(e) => {
            return error_response(
                400,
                "invalid_json",
                &format!("invalid RUM beacon payload: {e}"),
                Some(request_id),
                None,
            );
        }
    };
    match ingest_rum(database, session, input) {
        Ok(()) => HttpResponse::json_value(200, &json!({ "ok": true })),
        Err(err) => query_error(&err, request_id, None),
    }
}

fn percentile_sorted(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = (((sorted.len() - 1) as f64) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

#[derive(Serialize)]
struct ServiceSummary {
    service: String,
    requests: u64,
    errors: u64,
    error_rate_pct: f64,
    avg_ms: f64,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
    last_seen_us: i64,
}

pub(crate) fn apm_services(
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(err) = ensure_observability_schema(database, session) {
        return query_error(&err, request_id, None);
    }
    let res = match database.execute_as(
        session,
        "otel_traces | sort start_time_us desc | pick service, duration_ms, status, end_time_us | take 5000",
    ) {
        Ok(r) => r,
        Err(err) => return query_error(&err, request_id, None),
    };
    struct Acc {
        requests: u64,
        errors: u64,
        durations: Vec<f64>,
        last_seen_us: i64,
    }
    let mut by_svc: BTreeMap<String, Acc> = BTreeMap::new();
    for row in &res.rows {
        let svc = value_str(row.first()).unwrap_or_else(|| "unknown".to_owned());
        let dur = value_f64(row.get(1));
        let is_err = value_str(row.get(2)).as_deref() == Some("ERROR");
        let end_us = value_i64(row.get(3));
        let entry = by_svc.entry(svc).or_insert(Acc {
            requests: 0,
            errors: 0,
            durations: Vec::new(),
            last_seen_us: end_us,
        });
        entry.requests += 1;
        if is_err {
            entry.errors += 1;
        }
        entry.durations.push(dur);
        entry.last_seen_us = entry.last_seen_us.max(end_us);
    }
    let mut services: Vec<ServiceSummary> = by_svc
        .into_iter()
        .map(|(service, mut acc)| {
            acc.durations.sort_by(|a, b| a.total_cmp(b));
            let sum: f64 = acc.durations.iter().sum();
            let avg_ms = if acc.requests > 0 {
                sum / acc.requests as f64
            } else {
                0.0
            };
            let error_rate_pct = if acc.requests > 0 {
                (acc.errors as f64 / acc.requests as f64) * 100.0
            } else {
                0.0
            };
            ServiceSummary {
                service,
                requests: acc.requests,
                errors: acc.errors,
                error_rate_pct,
                avg_ms,
                p50_ms: percentile_sorted(&acc.durations, 0.50),
                p95_ms: percentile_sorted(&acc.durations, 0.95),
                p99_ms: percentile_sorted(&acc.durations, 0.99),
                last_seen_us: acc.last_seen_us,
            }
        })
        .collect();
    services.sort_by(|a, b| {
        b.requests
            .cmp(&a.requests)
            .then_with(|| a.service.cmp(&b.service))
    });
    HttpResponse::json_value(200, &json!({ "services": services }))
}

/// Resolves the `range` (15m, 1h, 4h, 24h, 7d) and optional `end_us` query
/// parameters into a half-open `[start_us, end_us)` window ending now by default.
fn range_window(params: &HashMap<String, String>) -> (i64, i64) {
    let span_secs: i64 = match params.get("range").map(String::as_str) {
        Some("15m") => 15 * 60,
        Some("4h") => 4 * 3600,
        Some("24h") => 24 * 3600,
        Some("7d") => 7 * 24 * 3600,
        _ => 3600,
    };
    let now_us = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX))
        .unwrap_or(0);
    let end_us = params
        .get("end_us")
        .and_then(|s| s.parse::<i64>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(now_us);
    (end_us.saturating_sub(span_secs * 1_000_000), end_us)
}

/// Upper bounds (ms) of the latency histogram buckets; the last bucket is open.
const LATENCY_EDGES_MS: &[f64] = &[
    1.0, 2.0, 5.0, 10.0, 20.0, 50.0, 100.0, 200.0, 500.0, 1000.0, 2000.0, 5000.0, 10000.0,
];

#[derive(Default)]
struct BucketAcc {
    requests: u64,
    errors: u64,
    durations: Vec<f64>,
}

impl BucketAcc {
    fn push(&mut self, dur: f64, is_err: bool) {
        self.requests += 1;
        if is_err {
            self.errors += 1;
        }
        self.durations.push(dur);
    }

    fn percentiles(&mut self) -> (Option<f64>, Option<f64>, Option<f64>) {
        if self.durations.is_empty() {
            return (None, None, None);
        }
        self.durations.sort_by(|a, b| a.total_cmp(b));
        (
            Some(percentile_sorted(&self.durations, 0.50)),
            Some(percentile_sorted(&self.durations, 0.95)),
            Some(percentile_sorted(&self.durations, 0.99)),
        )
    }
}

/// Bucketed RED metrics (rate, errors, duration) over a time window, plus a
/// latency histogram, per-service sparklines and per-operation breakdown. Every
/// value is computed from stored spans; empty buckets stay empty.
pub(crate) fn apm_timeseries(
    request: &HttpRequest,
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(err) = ensure_observability_schema(database, session) {
        return query_error(&err, request_id, None);
    }
    let params = parse_query_map(&request.query);
    let (start_us, end_us) = range_window(&params);
    let bucket_count = params
        .get("buckets")
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(60)
        .clamp(6, 240);
    let filter_svc = params
        .get("service")
        .map(String::as_str)
        .filter(|s| !s.is_empty());
    let filter_op = params
        .get("operation")
        .map(String::as_str)
        .filter(|s| !s.is_empty());
    let bucket_us = ((end_us - start_us) / bucket_count as i64).max(1);

    let res = match database.execute_with_as(
        session,
        "otel_traces | where start_time_us >= $1 and start_time_us < $2 | pick service, operation, duration_ms, status, start_time_us, kind | take 200001",
        &[Value::I64(start_us), Value::I64(end_us)],
    ) {
        Ok(r) => r,
        Err(err) => return query_error(&err, request_id, None),
    };

    // One extra row tells us the window held more spans than we aggregate.
    const MAX_SPANS: usize = 200_000;
    let truncated = res.rows.len() > MAX_SPANS;
    let mut buckets: Vec<BucketAcc> = (0..bucket_count).map(|_| BucketAcc::default()).collect();
    let mut histogram: Vec<(u64, u64)> = vec![(0, 0); LATENCY_EDGES_MS.len() + 1];
    let mut per_service: BTreeMap<String, (Vec<BucketAcc>, BucketAcc)> = BTreeMap::new();
    let mut per_op: BTreeMap<String, (BucketAcc, f64, String)> = BTreeMap::new();
    let mut total = BucketAcc::default();

    for row in res.rows.iter().take(MAX_SPANS) {
        let svc = value_str(row.first()).unwrap_or_else(|| "unknown".to_owned());
        let op = value_str(row.get(1)).unwrap_or_else(|| "unnamed".to_owned());
        let dur = value_f64(row.get(2));
        let is_err = value_str(row.get(3)).as_deref() == Some("ERROR");
        let ts = value_i64(row.get(4));
        let kind = value_str(row.get(5)).unwrap_or_default();
        let idx = usize::try_from((ts - start_us) / bucket_us)
            .unwrap_or(0)
            .min(bucket_count - 1);

        // Sparklines cover every service, regardless of the service filter.
        let (svc_buckets, svc_total) = per_service.entry(svc.clone()).or_insert_with(|| {
            (
                (0..bucket_count).map(|_| BucketAcc::default()).collect(),
                BucketAcc::default(),
            )
        });
        svc_buckets[idx].push(dur, is_err);
        svc_total.push(dur, is_err);

        if filter_svc.is_some_and(|s| s != svc) {
            continue;
        }
        if filter_svc.is_some() {
            let entry = per_op
                .entry(op.clone())
                .or_insert_with(|| (BucketAcc::default(), 0.0, kind.clone()));
            entry.0.push(dur, is_err);
            entry.1 += dur;
        }
        if filter_op.is_some_and(|o| o != op) {
            continue;
        }
        buckets[idx].push(dur, is_err);
        total.push(dur, is_err);
        let slot = LATENCY_EDGES_MS
            .iter()
            .position(|edge| dur <= *edge)
            .unwrap_or(LATENCY_EDGES_MS.len());
        histogram[slot].0 += 1;
        if is_err {
            histogram[slot].1 += 1;
        }
    }

    let series: Vec<JsonValue> = buckets
        .iter_mut()
        .enumerate()
        .map(|(i, b)| {
            let (p50, p95, p99) = b.percentiles();
            json!({
                "t_us": start_us + i as i64 * bucket_us,
                "requests": b.requests,
                "errors": b.errors,
                "p50_ms": p50,
                "p95_ms": p95,
                "p99_ms": p99,
            })
        })
        .collect();

    let hist: Vec<JsonValue> = histogram
        .iter()
        .enumerate()
        .map(|(i, (count, errors))| {
            json!({
                "lo_ms": if i == 0 { 0.0 } else { LATENCY_EDGES_MS[i - 1] },
                "hi_ms": LATENCY_EDGES_MS.get(i).copied(),
                "count": count,
                "errors": errors,
            })
        })
        .collect();

    let sparks: Vec<JsonValue> = per_service
        .into_iter()
        .map(|(service, (mut bs, mut total))| {
            let requests: Vec<u64> = bs.iter().map(|b| b.requests).collect();
            let errors: Vec<u64> = bs.iter().map(|b| b.errors).collect();
            let p95: Vec<Option<f64>> = bs.iter_mut().map(|b| b.percentiles().1).collect();
            let (t50, t95, t99) = total.percentiles();
            json!({
                "service": service,
                "requests": requests,
                "errors": errors,
                "p95_ms": p95,
                "totals": {
                    "requests": total.requests,
                    "errors": total.errors,
                    "p50_ms": t50,
                    "p95_ms": t95,
                    "p99_ms": t99,
                },
            })
        })
        .collect();

    let total_time: f64 = per_op.values().map(|(_, t, _)| *t).sum();
    let mut ops: Vec<JsonValue> = per_op
        .into_iter()
        .map(|(operation, (mut acc, time_ms, kind))| {
            let (p50, p95, p99) = acc.percentiles();
            json!({
                "operation": operation,
                "kind": kind,
                "requests": acc.requests,
                "errors": acc.errors,
                "p50_ms": p50,
                "p95_ms": p95,
                "p99_ms": p99,
                "total_ms": time_ms,
                "time_share_pct": if total_time > 0.0 { time_ms / total_time * 100.0 } else { 0.0 },
            })
        })
        .collect();
    ops.sort_by(|a, b| {
        b["total_ms"]
            .as_f64()
            .unwrap_or(0.0)
            .total_cmp(&a["total_ms"].as_f64().unwrap_or(0.0))
    });

    let (p50, p95, p99) = total.percentiles();
    HttpResponse::json_value(
        200,
        &json!({
            "start_us": start_us,
            "end_us": end_us,
            "bucket_us": bucket_us,
            "truncated": truncated,
            "totals": {
                "requests": total.requests,
                "errors": total.errors,
                "p50_ms": p50,
                "p95_ms": p95,
                "p99_ms": p99,
            },
            "series": series,
            "histogram": hist,
            "services": sparks,
            "operations": ops,
        }),
    )
}

pub(crate) fn parse_query_map(query: &str) -> HashMap<String, String> {
    if query.is_empty() {
        return HashMap::new();
    }
    query_pairs(query, 32)
        .unwrap_or_default()
        .into_iter()
        .collect()
}

pub(crate) fn apm_traces(
    request: &HttpRequest,
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(err) = ensure_observability_schema(database, session) {
        return query_error(&err, request_id, None);
    }
    let params = parse_query_map(&request.query);
    let filter_svc = params
        .get("service")
        .map(String::as_str)
        .filter(|s| !s.is_empty());
    let filter_status = params
        .get("status")
        .map(String::as_str)
        .filter(|s| !s.is_empty());
    let min_ms = params
        .get("min_ms")
        .and_then(|s| s.parse::<f64>().ok())
        .filter(|v| v.is_finite() && *v >= 0.0);
    let limit = params
        .get("limit")
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(50)
        .clamp(1, 1000);

    // With `range`, only spans that started inside the window are grouped.
    let res = if params.contains_key("range") {
        let (start_us, end_us) = range_window(&params);
        database.execute_with_as(
            session,
            "otel_traces | where start_time_us >= $1 and start_time_us < $2 | sort start_time_us desc | pick trace_id, span_id, parent_span_id, service, operation, start_time_us, end_time_us, duration_ms, status | take 20000",
            &[Value::I64(start_us), Value::I64(end_us)],
        )
    } else {
        database.execute_as(
            session,
            "otel_traces | sort start_time_us desc | pick trace_id, span_id, parent_span_id, service, operation, start_time_us, end_time_us, duration_ms, status | take 5000",
        )
    };
    let res = match res {
        Ok(r) => r,
        Err(err) => return query_error(&err, request_id, None),
    };

    #[derive(Serialize)]
    struct TraceSummary {
        trace_id: String,
        root_service: String,
        root_operation: String,
        start_time_us: i64,
        end_time_us: i64,
        duration_ms: f64,
        span_count: usize,
        error_count: usize,
        status: String,
        services: BTreeSet<String>,
    }

    let mut groups: HashMap<String, TraceSummary> = HashMap::new();
    let mut has_root: HashMap<String, bool> = HashMap::new();
    for row in &res.rows {
        let trace_id = value_str(row.first()).unwrap_or_default();
        if trace_id.is_empty() {
            continue;
        }
        let parent_id = value_str(row.get(2)).unwrap_or_default();
        let svc = value_str(row.get(3)).unwrap_or_else(|| "unknown".to_owned());
        let op = value_str(row.get(4)).unwrap_or_else(|| "unnamed".to_owned());
        let start_us = value_i64(row.get(5));
        let end_us = value_i64(row.get(6));
        let dur_ms = value_f64(row.get(7));
        let status = value_str(row.get(8)).unwrap_or_else(|| "UNSET".to_owned());
        let is_err = status == "ERROR";

        let summary = groups
            .entry(trace_id.clone())
            .or_insert_with(|| TraceSummary {
                trace_id: trace_id.clone(),
                root_service: svc.clone(),
                root_operation: op.clone(),
                start_time_us: start_us,
                end_time_us: end_us,
                duration_ms: dur_ms,
                span_count: 0,
                error_count: 0,
                status: "OK".to_owned(),
                services: BTreeSet::new(),
            });
        summary.span_count += 1;
        if is_err {
            summary.error_count += 1;
            summary.status = "ERROR".to_owned();
        }
        summary.services.insert(svc.clone());
        let is_explicit_root = parent_id.is_empty();
        if is_explicit_root && !*has_root.get(&trace_id).unwrap_or(&false) {
            summary.root_service = svc;
            summary.root_operation = op;
            has_root.insert(trace_id.clone(), true);
        } else if !*has_root.get(&trace_id).unwrap_or(&false) && start_us < summary.start_time_us {
            summary.root_service = svc;
            summary.root_operation = op;
        }
        summary.start_time_us = summary.start_time_us.min(start_us);
        summary.end_time_us = summary.end_time_us.max(end_us);
        let wall_ms = ((summary.end_time_us - summary.start_time_us).max(0) as f64) / 1000.0;
        summary.duration_ms = summary.duration_ms.max(dur_ms).max(wall_ms);
    }

    let mut traces: Vec<TraceSummary> = groups
        .into_values()
        .filter(|t| filter_svc.is_none_or(|s| t.services.contains(s)))
        .filter(|t| filter_status.is_none_or(|st| t.status.eq_ignore_ascii_case(st)))
        .filter(|t| min_ms.is_none_or(|m| t.duration_ms >= m))
        .collect();
    traces.sort_by_key(|b| std::cmp::Reverse(b.start_time_us));
    traces.truncate(limit);
    HttpResponse::json_value(200, &json!({ "traces": traces }))
}

pub(crate) fn apm_trace_detail(
    trace_id: &str,
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if trace_id.is_empty() || trace_id.len() > 64 {
        return error_response(
            400,
            "invalid_trace_id",
            "invalid trace_id",
            Some(request_id),
            None,
        );
    }
    if let Err(err) = ensure_observability_schema(database, session) {
        return query_error(&err, request_id, None);
    }
    let tid = txt(trace_id);
    let spans_res = match database.execute_with_as(
        session,
        "otel_traces | where trace_id == $1 | sort start_time_us asc | take 1000",
        std::slice::from_ref(&tid),
    ) {
        Ok(r) => r,
        Err(err) => return query_error(&err, request_id, None),
    };
    let logs_res = match database.execute_with_as(
        session,
        "otel_logs | where trace_id == $1 | sort ts_us asc | take 500",
        std::slice::from_ref(&tid),
    ) {
        Ok(r) => r,
        Err(err) => return query_error(&err, request_id, None),
    };
    let profiles_res = match database.execute_with_as(
        session,
        "otel_profiles | where trace_id == $1 | sort ts_us asc | take 100",
        &[tid],
    ) {
        Ok(r) => r,
        Err(err) => return query_error(&err, request_id, None),
    };

    let mut span_objs = rows_to_objects(&spans_res);
    let mut parent_of: HashMap<String, String> = HashMap::new();
    let mut min_start = i64::MAX;
    let mut max_end = i64::MIN;
    for sp in &span_objs {
        let sid = sp
            .get("span_id")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_owned();
        let pid = sp
            .get("parent_span_id")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_owned();
        if !sid.is_empty() {
            parent_of.insert(sid, pid);
        }
        if let Some(st) = sp.get("start_time_us").and_then(|v| v.as_i64()) {
            min_start = min_start.min(st);
        }
        if let Some(en) = sp.get("end_time_us").and_then(|v| v.as_i64()) {
            max_end = max_end.max(en);
        }
    }
    for sp in &mut span_objs {
        let mut depth = 0usize;
        let mut cur = sp
            .get("parent_span_id")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_owned();
        let mut seen = BTreeSet::new();
        while !cur.is_empty() && depth < 32 && seen.insert(cur.clone()) {
            depth += 1;
            cur = parent_of.get(&cur).cloned().unwrap_or_default();
        }
        let st = sp
            .get("start_time_us")
            .and_then(|v| v.as_i64())
            .unwrap_or(0);
        let rel_ms = if min_start != i64::MAX {
            ((st - min_start).max(0) as f64) / 1000.0
        } else {
            0.0
        };
        sp.insert("depth".to_owned(), json!(depth));
        sp.insert("offset_ms".to_owned(), json!(rel_ms));
    }
    let total_duration_ms = if min_start != i64::MAX && max_end >= min_start {
        ((max_end - min_start) as f64) / 1000.0
    } else {
        0.0
    };
    HttpResponse::json_value(
        200,
        &json!({
            "trace_id": trace_id,
            "start_time_us": if min_start == i64::MAX { 0 } else { min_start },
            "total_duration_ms": total_duration_ms,
            "spans": span_objs,
            "logs": rows_to_objects(&logs_res),
            "profiles": rows_to_objects(&profiles_res),
        }),
    )
}

pub(crate) fn apm_service_map(
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(err) = ensure_observability_schema(database, session) {
        return query_error(&err, request_id, None);
    }
    let edge_res = match database.execute_as(session, "otel_service_edges | take 1000") {
        Ok(r) => r,
        Err(err) => return query_error(&err, request_id, None),
    };
    let span_res = match database.execute_as(
        session,
        "otel_traces | sort start_time_us desc | pick service, duration_ms, status | take 5000",
    ) {
        Ok(r) => r,
        Err(err) => return query_error(&err, request_id, None),
    };

    #[derive(Default, Serialize)]
    struct NodeStats {
        id: String,
        requests: u64,
        errors: u64,
        total_ms: f64,
        avg_ms: f64,
        kind: String,
    }
    let mut nodes: BTreeMap<String, NodeStats> = BTreeMap::new();
    for row in &span_res.rows {
        let svc = value_str(row.first()).unwrap_or_else(|| "unknown".to_owned());
        let dur = value_f64(row.get(1));
        let err = value_str(row.get(2)).as_deref() == Some("ERROR");
        let n = nodes.entry(svc.clone()).or_insert_with(|| NodeStats {
            id: svc,
            kind: "service".to_owned(),
            ..Default::default()
        });
        n.requests += 1;
        if err {
            n.errors += 1;
        }
        n.total_ms += dur;
    }

    let mut edges_out = Vec::with_capacity(edge_res.rows.len());
    for row in &edge_res.rows {
        let edge_key = value_str(row.first()).unwrap_or_default();
        let src = value_str(row.get(1)).unwrap_or_default();
        let dst = value_str(row.get(2)).unwrap_or_default();
        let kind = value_str(row.get(3)).unwrap_or_else(|| "service".to_owned());
        let calls = value_u64(row.get(4));
        let errors = value_u64(row.get(5));
        let total_ms = value_f64(row.get(6));
        let max_ms = value_f64(row.get(7));
        let last_seen_us = value_i64(row.get(8));
        nodes.entry(src.clone()).or_insert_with(|| NodeStats {
            id: src.clone(),
            kind: "service".to_owned(),
            ..Default::default()
        });
        nodes.entry(dst.clone()).or_insert_with(|| NodeStats {
            id: dst.clone(),
            kind: kind.clone(),
            ..Default::default()
        });
        edges_out.push(json!({
            "edge_key": edge_key,
            "source": src,
            "target": dst,
            "kind": kind,
            "calls": calls,
            "errors": errors,
            "avg_ms": if calls > 0 { total_ms / calls as f64 } else { 0.0 },
            "max_ms": max_ms,
            "last_seen_us": last_seen_us
        }));
    }
    for n in nodes.values_mut() {
        if n.requests > 0 {
            n.avg_ms = n.total_ms / n.requests as f64;
        }
    }
    HttpResponse::json_value(
        200,
        &json!({
            "nodes": nodes.into_values().collect::<Vec<_>>(),
            "edges": edges_out
        }),
    )
}

pub(crate) fn apm_errors(
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(err) = ensure_observability_schema(database, session) {
        return query_error(&err, request_id, None);
    }
    match database.execute_as(
        session,
        "otel_error_groups | sort last_seen_us desc | take 200",
    ) {
        Ok(res) => HttpResponse::json_value(200, &json!({ "errors": rows_to_objects(&res) })),
        Err(err) => query_error(&err, request_id, None),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateErrorStatusBody {
    status: String,
}

pub(crate) fn apm_update_error_status(
    fingerprint: &str,
    request: &HttpRequest,
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if !is_json(request.header("content-type")) {
        return error_response(
            415,
            "unsupported_media_type",
            "the body must be application/json",
            Some(request_id),
            None,
        );
    }
    let body: UpdateErrorStatusBody = match serde_json::from_slice(&request.body) {
        Ok(v) => v,
        Err(e) => {
            return error_response(
                400,
                "invalid_json",
                &format!("invalid status payload: {e}"),
                Some(request_id),
                None,
            );
        }
    };
    let status = body.status.trim().to_ascii_lowercase();
    if !matches!(status.as_str(), "open" | "resolved" | "ignored") {
        return error_response(
            400,
            "invalid_status",
            "`status` must be open, resolved, or ignored",
            Some(request_id),
            None,
        );
    }
    if let Err(err) = ensure_observability_schema(database, session) {
        return query_error(&err, request_id, None);
    }
    match database.execute_with_as(
        session,
        "otel_error_groups | where fingerprint == $1 | set { status: $2 }",
        &[txt(fingerprint), txt(&status)],
    ) {
        Ok(res) if res.affected > 0 => {
            HttpResponse::json_value(200, &json!({ "ok": true, "status": status }))
        }
        Ok(_) => error_response(
            404,
            "not_found",
            "error group not found",
            Some(request_id),
            None,
        ),
        Err(err) => query_error(&err, request_id, None),
    }
}

struct FlameNode {
    name: String,
    value: u64,
    children: BTreeMap<String, FlameNode>,
}

impl FlameNode {
    fn new(name: &str) -> Self {
        Self {
            name: name.to_owned(),
            value: 0,
            children: BTreeMap::new(),
        }
    }

    fn insert(&mut self, stack: &[String], val: u64) {
        self.value = self.value.saturating_add(val);
        if let Some((head, tail)) = stack.split_first() {
            let child = self
                .children
                .entry(head.clone())
                .or_insert_with(|| FlameNode::new(head));
            child.insert(tail, val);
        }
    }

    fn to_json(&self) -> JsonValue {
        let mut children: Vec<&FlameNode> = self.children.values().collect();
        children.sort_by(|a, b| b.value.cmp(&a.value).then_with(|| a.name.cmp(&b.name)));
        json!({
            "name": self.name,
            "value": self.value,
            "children": children.into_iter().map(FlameNode::to_json).collect::<Vec<_>>()
        })
    }
}

pub(crate) fn apm_profiles(
    request: &HttpRequest,
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(err) = ensure_observability_schema(database, session) {
        return query_error(&err, request_id, None);
    }
    let qparams = parse_query_map(&request.query);
    let res = if let Some(tid) = qparams.get("trace_id").filter(|s| !s.is_empty()) {
        database.execute_with_as(
            session,
            "otel_profiles | where trace_id == $1 | sort ts_us desc | take 100",
            &[txt(tid)],
        )
    } else if let Some(svc) = qparams.get("service").filter(|s| !s.is_empty()) {
        database.execute_with_as(
            session,
            "otel_profiles | where service == $1 | sort ts_us desc | take 100",
            &[txt(svc)],
        )
    } else {
        database.execute_as(session, "otel_profiles | sort ts_us desc | take 100")
    };
    let res = match res {
        Ok(r) => r,
        Err(err) => return query_error(&err, request_id, None),
    };
    let profiles = rows_to_objects(&res);
    let mut root = FlameNode::new("all");
    for p in &profiles {
        if let Some(samples) = p.get("samples").and_then(|v| v.as_array()) {
            for sample in samples {
                let stack: Vec<String> = sample
                    .get("stack")
                    .and_then(|v| v.as_array())
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|x| x.as_str().map(str::to_owned))
                            .collect()
                    })
                    .unwrap_or_default();
                let val = sample.get("value").and_then(|v| v.as_u64()).unwrap_or(0);
                if !stack.is_empty() && val > 0 {
                    root.insert(&stack, val);
                }
            }
        }
    }
    HttpResponse::json_value(
        200,
        &json!({
            "profiles": profiles,
            "flamegraph": root.to_json()
        }),
    )
}

fn p75(values: &mut [f64]) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    values.sort_by(|a, b| a.total_cmp(b));
    let idx = (((values.len() - 1) as f64) * 0.75).round() as usize;
    Some(values[idx.min(values.len() - 1)])
}

pub(crate) fn apm_rum(
    request: &HttpRequest,
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if let Err(err) = ensure_observability_schema(database, session) {
        return query_error(&err, request_id, None);
    }
    let qparams = parse_query_map(&request.query);
    let res = if let Some(svc) = qparams.get("service").filter(|s| !s.is_empty()) {
        database.execute_with_as(
            session,
            "otel_rum | where service == $1 | sort ts_us desc | take 1000",
            &[txt(svc)],
        )
    } else {
        database.execute_as(session, "otel_rum | sort ts_us desc | take 1000")
    };
    let res = match res {
        Ok(r) => r,
        Err(err) => return query_error(&err, request_id, None),
    };
    let beacons = rows_to_objects(&res);
    let mut lcp = Vec::new();
    let mut inp = Vec::new();
    let mut cls = Vec::new();
    let mut fcp = Vec::new();
    let mut ttfb = Vec::new();
    let mut total_errors = 0usize;
    struct PageAgg {
        views: usize,
        errors: usize,
        lcp: Vec<f64>,
        inp: Vec<f64>,
        cls: Vec<f64>,
    }
    let mut pages: BTreeMap<String, PageAgg> = BTreeMap::new();
    let mut recent_errors = Vec::new();

    for b in &beacons {
        let page = b
            .get("page_url")
            .and_then(|v| v.as_str())
            .unwrap_or("/")
            .to_owned();
        let pa = pages.entry(page).or_insert(PageAgg {
            views: 0,
            errors: 0,
            lcp: Vec::new(),
            inp: Vec::new(),
            cls: Vec::new(),
        });
        pa.views += 1;
        if let Some(v) = b.get("lcp_ms").and_then(|v| v.as_f64()) {
            lcp.push(v);
            pa.lcp.push(v);
        }
        if let Some(v) = b.get("inp_ms").and_then(|v| v.as_f64()) {
            inp.push(v);
            pa.inp.push(v);
        }
        if let Some(v) = b.get("cls").and_then(|v| v.as_f64()) {
            cls.push(v);
            pa.cls.push(v);
        }
        if let Some(v) = b.get("fcp_ms").and_then(|v| v.as_f64()) {
            fcp.push(v);
        }
        if let Some(v) = b.get("ttfb_ms").and_then(|v| v.as_f64()) {
            ttfb.push(v);
        }
        if let Some(err_msg) = b
            .get("error_message")
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
        {
            total_errors += 1;
            pa.errors += 1;
            if recent_errors.len() < 50 {
                recent_errors.push(json!({
                    "service": b.get("service"),
                    "page_url": b.get("page_url"),
                    "error_message": err_msg,
                    "error_stack": b.get("error_stack"),
                    "trace_id": b.get("trace_id"),
                    "ts_us": b.get("ts_us"),
                }));
            }
        }
    }

    let page_rows: Vec<JsonValue> = pages
        .into_iter()
        .map(|(url, mut pa)| {
            json!({
                "page_url": url,
                "views": pa.views,
                "errors": pa.errors,
                "p75_lcp_ms": p75(&mut pa.lcp),
                "p75_inp_ms": p75(&mut pa.inp),
                "p75_cls": p75(&mut pa.cls),
            })
        })
        .collect();

    // Share of samples in Google's good / needs-improvement / poor bands.
    fn bands(values: &[f64], good: f64, poor: f64) -> JsonValue {
        let good_n = values.iter().filter(|v| **v <= good).count();
        let poor_n = values.iter().filter(|v| **v > poor).count();
        json!({
            "good": good_n,
            "needs_improvement": values.len() - good_n - poor_n,
            "poor": poor_n,
        })
    }
    let distribution = json!({
        "lcp": bands(&lcp, 2500.0, 4000.0),
        "inp": bands(&inp, 200.0, 500.0),
        "cls": bands(&cls, 0.1, 0.25),
        "fcp": bands(&fcp, 1800.0, 3000.0),
        "ttfb": bands(&ttfb, 800.0, 1800.0),
    });

    HttpResponse::json_value(
        200,
        &json!({
            "distribution": distribution,
            "total_beacons": beacons.len(),
            "total_errors": total_errors,
            "vitals": {
                "p75_lcp_ms": p75(&mut lcp),
                "p75_inp_ms": p75(&mut inp),
                "p75_cls": p75(&mut cls),
                "p75_fcp_ms": p75(&mut fcp),
                "p75_ttfb_ms": p75(&mut ttfb),
            },
            "pages": page_rows,
            "errors": recent_errors,
        }),
    )
}

pub(crate) fn apm_synthetics_list(
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    let monitors = match list_monitors(database, session) {
        Ok(m) => m,
        Err(err) => return query_error(&err, request_id, None),
    };
    let runs = match list_runs(database, session, 200) {
        Ok(r) => r,
        Err(err) => return query_error(&err, request_id, None),
    };
    #[derive(Default, Clone, Copy)]
    struct MonitorStats<'a> {
        total: usize,
        ok: usize,
        latency_sum: f64,
        last_status: Option<&'a str>,
        last_ts: Option<i64>,
    }

    let mut stats_by_monitor: HashMap<u64, MonitorStats<'_>> = HashMap::new();
    for r in &runs {
        let st = stats_by_monitor.entry(r.monitor_id).or_default();
        st.total += 1;
        if r.status == "ok" {
            st.ok += 1;
        }
        st.latency_sum += r.latency_ms;
        if st.last_status.is_none() {
            st.last_status = Some(r.status.as_str());
            st.last_ts = Some(r.ts_us);
        }
    }
    let monitor_summaries: Vec<JsonValue> = monitors
        .iter()
        .map(|m| {
            let st = stats_by_monitor.get(&m.id).copied().unwrap_or_default();
            json!({
                "id": m.id,
                "name": m.name,
                "kind": m.kind,
                "target": m.target,
                "method": m.method,
                "expected_status": m.expected_status,
                "assert_body_contains": m.assert_body_contains,
                "interval_secs": m.interval_secs,
                "timeout_ms": m.timeout_ms,
                "enabled": m.enabled,
                "total_runs": st.total,
                "uptime_pct": if st.total > 0 { Some((st.ok as f64 / st.total as f64) * 100.0) } else { None },
                "avg_latency_ms": if st.total > 0 { Some(st.latency_sum / st.total as f64) } else { None },
                "last_status": st.last_status,
                "last_run_us": st.last_ts,
            })
        })
        .collect();
    HttpResponse::json_value(200, &json!({ "monitors": monitor_summaries, "runs": runs }))
}

pub(crate) fn apm_synthetics_create(
    request: &HttpRequest,
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    if !is_json(request.header("content-type")) {
        return error_response(
            415,
            "unsupported_media_type",
            "the body must be application/json",
            Some(request_id),
            None,
        );
    }
    let input: CreateSyntheticInput = match serde_json::from_slice(&request.body) {
        Ok(v) => v,
        Err(e) => {
            return error_response(
                400,
                "invalid_json",
                &format!("invalid synthetic monitor payload: {e}"),
                Some(request_id),
                None,
            );
        }
    };
    match create_monitor(database, session, input) {
        Ok(id) => HttpResponse::json_value(200, &json!({ "id": id })),
        Err(err) => query_error(&err, request_id, None),
    }
}

pub(crate) fn apm_synthetics_delete(
    id_str: &str,
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    let Ok(id) = id_str.parse::<u64>() else {
        return error_response(
            400,
            "invalid_id",
            "invalid monitor id",
            Some(request_id),
            None,
        );
    };
    match delete_monitor(database, session, id) {
        Ok(true) => HttpResponse::json_value(200, &json!({ "deleted": true })),
        Ok(false) => error_response(
            404,
            "not_found",
            "monitor not found",
            Some(request_id),
            None,
        ),
        Err(err) => query_error(&err, request_id, None),
    }
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct RunSyntheticsBody {
    #[serde(default)]
    monitor_id: Option<u64>,
}

pub(crate) fn apm_synthetics_run(
    request: &HttpRequest,
    session: &Session,
    database: &Arc<Database>,
    request_id: &str,
) -> HttpResponse {
    let monitor_id = if request.body.is_empty() {
        None
    } else {
        if !is_json(request.header("content-type")) {
            return error_response(
                415,
                "unsupported_media_type",
                "the body must be application/json",
                Some(request_id),
                None,
            );
        }
        let body: RunSyntheticsBody = match serde_json::from_slice(&request.body) {
            Ok(v) => v,
            Err(e) => {
                return error_response(
                    400,
                    "invalid_json",
                    &format!("invalid synthetics run request: {e}"),
                    Some(request_id),
                    None,
                );
            }
        };
        body.monitor_id
    };
    match run_monitors(database, session, monitor_id) {
        Ok(runs) => HttpResponse::json_value(200, &json!({ "runs": runs })),
        Err(err) => query_error(&err, request_id, None),
    }
}

pub(crate) fn apm_sampling_get(context: &HttpContext) -> HttpResponse {
    HttpResponse::json_value(200, &context.otlp_sampler.policy())
}

pub(crate) fn apm_sampling_put(
    request: &HttpRequest,
    session: &Session,
    database: &Arc<Database>,
    context: &HttpContext,
    request_id: &str,
) -> HttpResponse {
    if let Err(err) = spyd_query::security::authorize_manage(database.catalog().as_ref(), session) {
        return query_error(&err, request_id, None);
    }
    if !is_json(request.header("content-type")) {
        return error_response(
            415,
            "unsupported_media_type",
            "the body must be application/json",
            Some(request_id),
            None,
        );
    }
    let policy: TailSamplingPolicy = match serde_json::from_slice(&request.body) {
        Ok(p) => p,
        Err(e) => {
            return error_response(
                400,
                "invalid_json",
                &format!("invalid tail sampling policy: {e}"),
                Some(request_id),
                None,
            );
        }
    };
    if let Err(err) = context.otlp_sampler.set_policy(policy.clone()) {
        return query_error(&err, request_id, None);
    }
    HttpResponse::json_value(200, &policy)
}
