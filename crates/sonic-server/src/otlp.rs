//! OTLP/HTTP JSON export for server metrics and query spans.
//!
//! The exporter is deliberately small: it posts standard OTLP JSON to a
//! collector over plain HTTP and drops telemetry when the collector is
//! unreachable. Telemetry must never block or fail a query.

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread::{self, JoinHandle};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;
use serde_json::{Value, json};
use sonic_core::{SonicError, SonicResult};

use crate::metrics::Metrics;

const METRICS_INTERVAL: Duration = Duration::from_secs(10);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const IO_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, PartialEq, Eq)]
struct Endpoint {
    authority: String,
    path: String,
}

impl Endpoint {
    fn parse(value: &str) -> SonicResult<Endpoint> {
        let rest = value.strip_prefix("http://").ok_or_else(|| {
            SonicError::InvalidArgument(
                "the OTLP endpoint must use plain HTTP, for example http://127.0.0.1:4318"
                    .to_owned(),
            )
        })?;
        let (authority, path) = match rest.split_once('/') {
            Some((authority, path)) => (authority, format!("/{}", path.trim_matches('/'))),
            None => (rest, String::new()),
        };
        if authority.is_empty() {
            return Err(SonicError::InvalidArgument(
                "the OTLP endpoint has no host".to_owned(),
            ));
        }
        Ok(Endpoint {
            authority: authority.to_owned(),
            path,
        })
    }

    fn signal_path(&self, signal: &str) -> String {
        format!("{}/v1/{signal}", self.path.trim_end_matches('/'))
    }

    fn address(&self) -> SonicResult<SocketAddr> {
        self.authority
            .to_socket_addrs()
            .map_err(|error| {
                SonicError::InvalidArgument(format!(
                    "the OTLP endpoint address is invalid: {error}"
                ))
            })?
            .next()
            .ok_or_else(|| {
                SonicError::InvalidArgument("the OTLP endpoint resolves to nothing".to_owned())
            })
    }
}

pub(crate) fn now_unix_nanos() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos().min(u64::MAX as u128) as u64)
        .unwrap_or(0)
}

struct SpanRecord {
    trace_id: [u8; 16],
    span_id: [u8; 8],
    name: String,
    start: u64,
    end: u64,
    attributes: Vec<(String, String)>,
    failed: bool,
}

/// One background telemetry producer.
pub(crate) struct OtlpExporter {
    sender: Sender<Option<SpanRecord>>,
    stopped: Arc<AtomicBool>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl OtlpExporter {
    pub(crate) fn start(endpoint: &str, metrics: Arc<Metrics>) -> SonicResult<Arc<OtlpExporter>> {
        let endpoint = Endpoint::parse(endpoint)?;
        endpoint.address()?;
        let (sender, receiver) = mpsc::channel();
        let stopped = Arc::new(AtomicBool::new(false));
        let thread = {
            let endpoint = endpoint.clone();
            let stopped = Arc::clone(&stopped);
            thread::Builder::new()
                .name("otlp-export".to_owned())
                .spawn(move || export_loop(endpoint, receiver, metrics, stopped))
                .map_err(|error| {
                    SonicError::Internal(format!("the OTLP exporter cannot start: {error}"))
                })?
        };
        Ok(Arc::new(OtlpExporter {
            sender,
            stopped,
            thread: Mutex::new(Some(thread)),
        }))
    }

    pub(crate) fn record_span(
        &self,
        name: &str,
        attributes: Vec<(String, String)>,
        start: u64,
        end: u64,
        failed: bool,
    ) {
        let mut trace_id = [0u8; 16];
        let mut span_id = [0u8; 8];
        if getrandom::getrandom(&mut trace_id).is_err()
            || getrandom::getrandom(&mut span_id).is_err()
        {
            return;
        }
        let _ = self.sender.send(Some(SpanRecord {
            trace_id,
            span_id,
            name: name.to_owned(),
            start,
            end,
            attributes,
            failed,
        }));
    }

    pub(crate) fn stop(&self) {
        if self.stopped.swap(true, Ordering::AcqRel) {
            return;
        }
        let _ = self.sender.send(None);
        if let Some(thread) = self.thread.lock().take() {
            let _ = thread.join();
        }
    }
}

impl Drop for OtlpExporter {
    fn drop(&mut self) {
        self.stop();
    }
}

fn export_loop(
    endpoint: Endpoint,
    receiver: Receiver<Option<SpanRecord>>,
    metrics: Arc<Metrics>,
    stopped: Arc<AtomicBool>,
) {
    let mut next_metrics = std::time::Instant::now();
    while !stopped.load(Ordering::Acquire) {
        if std::time::Instant::now() >= next_metrics {
            send_metrics(&endpoint, &metrics.snapshot());
            next_metrics = std::time::Instant::now() + METRICS_INTERVAL;
        }
        match receiver.recv_timeout(Duration::from_millis(100)) {
            Ok(Some(span)) => send_traces(&endpoint, &[span]),
            Ok(None) | Err(mpsc::RecvTimeoutError::Disconnected) => break,
            Err(mpsc::RecvTimeoutError::Timeout) => {}
        }
    }
}

fn send_metrics(endpoint: &Endpoint, snapshot: &crate::metrics::MetricsSnapshot) {
    let body = metrics_body(snapshot, now_unix_nanos());
    if let Ok(body) = serde_json::to_vec(&body) {
        let _ = post(endpoint, "metrics", &body);
    }
}

fn send_traces(endpoint: &Endpoint, spans: &[SpanRecord]) {
    let body = traces_body(spans);
    if let Ok(body) = serde_json::to_vec(&body) {
        let _ = post(endpoint, "traces", &body);
    }
}

fn post(endpoint: &Endpoint, signal: &str, body: &[u8]) -> std::io::Result<()> {
    let address = endpoint.address().map_err(std::io::Error::other)?;
    let mut stream = TcpStream::connect_timeout(&address, CONNECT_TIMEOUT)?;
    stream.set_read_timeout(Some(IO_TIMEOUT))?;
    stream.set_write_timeout(Some(IO_TIMEOUT))?;
    let path = endpoint.signal_path(signal);
    write!(
        stream,
        "POST {path} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n",
        endpoint.authority,
        body.len()
    )?;
    stream.write_all(body)?;
    stream.flush()?;
    let mut response = [0u8; 32];
    let _ = stream.read(&mut response);
    Ok(())
}

fn resource() -> Value {
    json!({
        "attributes": [
            {"key": "service.name", "value": {"stringValue": "sonicdb"}},
            {"key": "service.version", "value": {"stringValue": env!("CARGO_PKG_VERSION")}},
            {"key": "telemetry.sdk.name", "value": {"stringValue": "sonicdb"}},
            {"key": "telemetry.sdk.language", "value": {"stringValue": "rust"}},
        ]
    })
}

fn scope() -> Value {
    json!({"name": "sonicdb.server", "version": env!("CARGO_PKG_VERSION")})
}

fn metrics_body(snapshot: &crate::metrics::MetricsSnapshot, now: u64) -> Value {
    let time = now.to_string();
    let counter = |name: &str, value: u64| {
        json!({
            "name": name,
            "unit": "1",
            "sum": {
                "aggregationTemporality": 2,
                "isMonotonic": true,
                "dataPoints": [{"asInt": value.to_string(), "timeUnixNano": time}]
            }
        })
    };
    let gauge = |name: &str, value: u64| {
        json!({
            "name": name,
            "unit": "1",
            "gauge": {"dataPoints": [{"asInt": value.to_string(), "timeUnixNano": time}]}
        })
    };
    let mut bucket_counts = Vec::with_capacity(snapshot.query_latency_buckets.len());
    let mut previous = 0;
    for bucket in &snapshot.query_latency_buckets {
        bucket_counts.push((*bucket).saturating_sub(previous).to_string());
        previous = *bucket;
    }
    bucket_counts.push(
        snapshot
            .query_latency_count
            .saturating_sub(previous)
            .to_string(),
    );
    let bounds: Vec<f64> = [0.001, 0.005, 0.010, 0.050, 0.100, 0.500, 1.0, 5.0].to_vec();
    let histogram = json!({
        "name": "sonic.query.latency",
        "unit": "s",
        "histogram": {
            "aggregationTemporality": 2,
            "dataPoints": [{
                "timeUnixNano": time,
                "count": snapshot.query_latency_count.to_string(),
                "sum": snapshot.query_latency_sum_micros as f64 / 1_000_000.0,
                "bucketCounts": bucket_counts,
                "explicitBounds": bounds,
            }]
        }
    });
    let metrics = vec![
        counter("sonic.connections", snapshot.connections_total),
        gauge("sonic.active_connections", snapshot.active_connections),
        counter(
            "sonic.authentication_failures",
            snapshot.authentication_failures_total,
        ),
        counter("sonic.frames_rejected", snapshot.frames_rejected_total),
        counter("sonic.queries", snapshot.queries_total),
        counter("sonic.queries_failed", snapshot.queries_failed_total),
        counter("sonic.queries_cancelled", snapshot.queries_cancelled_total),
        counter("sonic.bytes_in", snapshot.bytes_in_total),
        counter("sonic.bytes_out", snapshot.bytes_out_total),
        counter("sonic.http_requests", snapshot.http_requests_total),
        counter(
            "sonic.http_requests_failed",
            snapshot.http_requests_failed_total,
        ),
        counter("sonic.prepared_created", snapshot.prepared_created_total),
        counter("sonic.prepared_hits", snapshot.prepared_hits_total),
        counter("sonic.prepared_expired", snapshot.prepared_expired_total),
        counter("sonic.prepared_missed", snapshot.prepared_missed_total),
        histogram,
    ];
    json!({
        "resourceMetrics": [{
            "resource": resource(),
            "scopeMetrics": [{"scope": scope(), "metrics": metrics}]
        }]
    })
}

fn traces_body(spans: &[SpanRecord]) -> Value {
    let spans: Vec<Value> = spans
        .iter()
        .map(|span| {
            let attributes: Vec<Value> = span
                .attributes
                .iter()
                .map(|(key, value)| json!({"key": key, "value": {"stringValue": value}}))
                .collect();
            json!({
                "traceId": hex(&span.trace_id),
                "spanId": hex(&span.span_id),
                "name": span.name,
                "kind": 1,
                "startTimeUnixNano": span.start.to_string(),
                "endTimeUnixNano": span.end.to_string(),
                "attributes": attributes,
                "status": {"code": if span.failed { 2 } else { 1 }}
            })
        })
        .collect();
    json!({
        "resourceSpans": [{
            "resource": resource(),
            "scopeSpans": [{"scope": scope(), "spans": spans}]
        }]
    })
}

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoints_keep_their_base_path_and_refuse_tls() {
        let endpoint = Endpoint::parse("http://127.0.0.1:4318/collector").unwrap();
        assert_eq!(endpoint.signal_path("metrics"), "/collector/v1/metrics");
        assert!(Endpoint::parse("https://127.0.0.1:4318").is_err());
        assert!(Endpoint::parse("127.0.0.1:4318").is_err());
    }

    #[test]
    fn the_payloads_name_the_service_and_the_signal() {
        let snapshot = crate::metrics::MetricsSnapshot::default();
        let body = metrics_body(&snapshot, 1);
        assert_eq!(
            body["resourceMetrics"][0]["resource"]["attributes"][0]["key"],
            "service.name"
        );
        assert!(
            body["resourceMetrics"][0]["scopeMetrics"][0]["metrics"]
                .as_array()
                .unwrap()
                .iter()
                .any(|metric| metric["name"] == "sonic.queries")
        );
        let span = SpanRecord {
            trace_id: [1; 16],
            span_id: [2; 8],
            name: "test".to_owned(),
            start: 1,
            end: 2,
            attributes: vec![("query_id".to_owned(), "1".to_owned())],
            failed: false,
        };
        let body = traces_body(&[span]);
        assert_eq!(
            body["resourceSpans"][0]["scopeSpans"][0]["spans"][0]["name"],
            "test"
        );
        assert_eq!(
            body["resourceSpans"][0]["scopeSpans"][0]["spans"][0]["traceId"],
            "01010101010101010101010101010101"
        );
    }
}
