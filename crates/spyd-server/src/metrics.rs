//! Operational counters exposed by the server.
//!
//! Counters are monotonic except for the active-connection gauge. Query
//! latency is recorded in fixed buckets so the exposition format has bounded
//! size and the server never allocates per observation. The metrics endpoint
//! is deliberately read-only and loopback-only; it must not become a second,
//! weaker query surface.

use std::fmt::Write;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use parking_lot::Mutex;

/// Upper bounds, in microseconds, of the latency histogram.
pub(crate) const LATENCY_BUCKETS_MICROS: [u64; 8] = [
    1_000, 5_000, 10_000, 50_000, 100_000, 500_000, 1_000_000, 5_000_000,
];

#[derive(Debug, Clone, Default)]
struct Histogram {
    buckets: [u64; LATENCY_BUCKETS_MICROS.len()],
    count: u64,
    sum_micros: u64,
}

/// A point-in-time view of the server's counters.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MetricsSnapshot {
    /// Connections accepted since the server started.
    pub connections_total: u64,
    /// Connections currently open.
    pub active_connections: u64,
    /// Rejected authentication attempts.
    pub authentication_failures_total: u64,
    /// Frames refused for size, checksum, or framing.
    pub frames_rejected_total: u64,
    /// Statements that reached execution.
    pub queries_total: u64,
    /// Statements that returned an error.
    pub queries_failed_total: u64,
    /// Statements stopped by a cancellation token.
    pub queries_cancelled_total: u64,
    /// Frame bytes read, including headers.
    pub bytes_in_total: u64,
    /// Frame bytes written, including headers.
    pub bytes_out_total: u64,
    /// HTTP API requests served.
    pub http_requests_total: u64,
    /// HTTP API requests that returned a status of 400 or above.
    pub http_requests_failed_total: u64,
    /// gRPC calls served, including the unauthenticated health probe.
    pub grpc_requests_total: u64,
    /// gRPC calls that returned a non-OK status.
    pub grpc_requests_failed_total: u64,
    /// Prepared statements created.
    pub prepared_created_total: u64,
    /// Prepared executions that found a live cached statement.
    pub prepared_hits_total: u64,
    /// Prepared executions refused because the plan expired.
    pub prepared_expired_total: u64,
    /// Prepared executions whose identifier was missing or not owned.
    pub prepared_missed_total: u64,
    /// Cumulative counts for the latency bucket bounds.
    pub query_latency_buckets: Vec<u64>,
    /// Number of latency observations.
    pub query_latency_count: u64,
    /// Sum of latency observations in microseconds.
    pub query_latency_sum_micros: u64,
}

/// The counters owned by one running server.
pub(crate) struct Metrics {
    connections_total: AtomicU64,
    active_connections: AtomicU64,
    authentication_failures_total: AtomicU64,
    frames_rejected_total: AtomicU64,
    queries_total: AtomicU64,
    queries_failed_total: AtomicU64,
    queries_cancelled_total: AtomicU64,
    bytes_in_total: AtomicU64,
    bytes_out_total: AtomicU64,
    http_requests_total: AtomicU64,
    http_requests_failed_total: AtomicU64,
    grpc_requests_total: AtomicU64,
    grpc_requests_failed_total: AtomicU64,
    prepared_created_total: AtomicU64,
    prepared_hits_total: AtomicU64,
    prepared_expired_total: AtomicU64,
    prepared_missed_total: AtomicU64,
    latency: Mutex<Histogram>,
}

impl Default for Metrics {
    fn default() -> Self {
        Metrics {
            connections_total: AtomicU64::new(0),
            active_connections: AtomicU64::new(0),
            authentication_failures_total: AtomicU64::new(0),
            frames_rejected_total: AtomicU64::new(0),
            queries_total: AtomicU64::new(0),
            queries_failed_total: AtomicU64::new(0),
            queries_cancelled_total: AtomicU64::new(0),
            bytes_in_total: AtomicU64::new(0),
            bytes_out_total: AtomicU64::new(0),
            http_requests_total: AtomicU64::new(0),
            http_requests_failed_total: AtomicU64::new(0),
            grpc_requests_total: AtomicU64::new(0),
            grpc_requests_failed_total: AtomicU64::new(0),
            prepared_created_total: AtomicU64::new(0),
            prepared_hits_total: AtomicU64::new(0),
            prepared_expired_total: AtomicU64::new(0),
            prepared_missed_total: AtomicU64::new(0),
            latency: Mutex::new(Histogram::default()),
        }
    }
}

impl Metrics {
    pub(crate) fn connection_opened(&self) {
        self.connections_total.fetch_add(1, Ordering::Relaxed);
        self.active_connections.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn connection_closed(&self) {
        self.active_connections.fetch_sub(1, Ordering::Relaxed);
    }

    pub(crate) fn authentication_failed(&self) {
        self.authentication_failures_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn frame_rejected(&self) {
        self.frames_rejected_total.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn bytes_in(&self, bytes: usize) {
        self.bytes_in_total
            .fetch_add(bytes as u64, Ordering::Relaxed);
    }

    pub(crate) fn bytes_out(&self, bytes: usize) {
        self.bytes_out_total
            .fetch_add(bytes as u64, Ordering::Relaxed);
    }

    pub(crate) fn http_request(&self, failed: bool) {
        self.http_requests_total.fetch_add(1, Ordering::Relaxed);
        if failed {
            self.http_requests_failed_total
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn grpc_request(&self, failed: bool) {
        self.grpc_requests_total.fetch_add(1, Ordering::Relaxed);
        if failed {
            self.grpc_requests_failed_total
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(crate) fn query(&self, elapsed: Duration, cancelled: bool, failed: bool) {
        self.queries_total.fetch_add(1, Ordering::Relaxed);
        if failed {
            self.queries_failed_total.fetch_add(1, Ordering::Relaxed);
        }
        if cancelled {
            self.queries_cancelled_total.fetch_add(1, Ordering::Relaxed);
        }
        let micros = elapsed.as_micros().min(u64::MAX as u128) as u64;
        let mut histogram = self.latency.lock();
        histogram.count = histogram.count.saturating_add(1);
        histogram.sum_micros = histogram.sum_micros.saturating_add(micros);
        for (index, bound) in LATENCY_BUCKETS_MICROS.iter().enumerate() {
            if micros <= *bound {
                histogram.buckets[index] = histogram.buckets[index].saturating_add(1);
            }
        }
    }

    pub(crate) fn prepared_created(&self) {
        self.prepared_created_total.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn prepared_hit(&self) {
        self.prepared_hits_total.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn prepared_expired(&self) {
        self.prepared_expired_total.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn prepared_missed(&self) {
        self.prepared_missed_total.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn snapshot(&self) -> MetricsSnapshot {
        let histogram = self.latency.lock();
        MetricsSnapshot {
            connections_total: self.connections_total.load(Ordering::Relaxed),
            active_connections: self.active_connections.load(Ordering::Relaxed),
            authentication_failures_total: self
                .authentication_failures_total
                .load(Ordering::Relaxed),
            frames_rejected_total: self.frames_rejected_total.load(Ordering::Relaxed),
            queries_total: self.queries_total.load(Ordering::Relaxed),
            queries_failed_total: self.queries_failed_total.load(Ordering::Relaxed),
            queries_cancelled_total: self.queries_cancelled_total.load(Ordering::Relaxed),
            bytes_in_total: self.bytes_in_total.load(Ordering::Relaxed),
            bytes_out_total: self.bytes_out_total.load(Ordering::Relaxed),
            http_requests_total: self.http_requests_total.load(Ordering::Relaxed),
            http_requests_failed_total: self.http_requests_failed_total.load(Ordering::Relaxed),
            grpc_requests_total: self.grpc_requests_total.load(Ordering::Relaxed),
            grpc_requests_failed_total: self.grpc_requests_failed_total.load(Ordering::Relaxed),
            prepared_created_total: self.prepared_created_total.load(Ordering::Relaxed),
            prepared_hits_total: self.prepared_hits_total.load(Ordering::Relaxed),
            prepared_expired_total: self.prepared_expired_total.load(Ordering::Relaxed),
            prepared_missed_total: self.prepared_missed_total.load(Ordering::Relaxed),
            query_latency_buckets: histogram.buckets.to_vec(),
            query_latency_count: histogram.count,
            query_latency_sum_micros: histogram.sum_micros,
        }
    }

    pub(crate) fn exposition(&self) -> String {
        let snapshot = self.snapshot();
        let mut out = String::new();
        let _ = writeln!(
            out,
            "# HELP spyd_connections_total Connections accepted since start.\n\
             # TYPE spyd_connections_total counter\n\
             spyd_connections_total {}",
            snapshot.connections_total
        );
        let _ = writeln!(
            out,
            "# HELP spyd_active_connections Open client connections.\n\
             # TYPE spyd_active_connections gauge\n\
             spyd_active_connections {}",
            snapshot.active_connections
        );
        let _ = writeln!(
            out,
            "# HELP spyd_authentication_failures_total Rejected authentication attempts.\n\
             # TYPE spyd_authentication_failures_total counter\n\
             spyd_authentication_failures_total {}",
            snapshot.authentication_failures_total
        );
        let _ = writeln!(
            out,
            "# HELP spyd_frames_rejected_total Frames refused for size, checksum, or framing.\n\
             # TYPE spyd_frames_rejected_total counter\n\
             spyd_frames_rejected_total {}",
            snapshot.frames_rejected_total
        );
        let _ = writeln!(
            out,
            "# HELP spyd_queries_total Statements executed.\n\
             # TYPE spyd_queries_total counter\n\
             spyd_queries_total {}",
            snapshot.queries_total
        );
        let _ = writeln!(
            out,
            "# HELP spyd_queries_failed_total Statements that returned an error.\n\
             # TYPE spyd_queries_failed_total counter\n\
             spyd_queries_failed_total {}",
            snapshot.queries_failed_total
        );
        let _ = writeln!(
            out,
            "# HELP spyd_queries_cancelled_total Statements stopped by cancellation.\n\
             # TYPE spyd_queries_cancelled_total counter\n\
             spyd_queries_cancelled_total {}",
            snapshot.queries_cancelled_total
        );
        let _ = writeln!(
            out,
            "# HELP spyd_bytes_in_total Frame bytes read.\n\
             # TYPE spyd_bytes_in_total counter\n\
             spyd_bytes_in_total {}",
            snapshot.bytes_in_total
        );
        let _ = writeln!(
            out,
            "# HELP spyd_bytes_out_total Frame bytes written.\n\
             # TYPE spyd_bytes_out_total counter\n\
             spyd_bytes_out_total {}",
            snapshot.bytes_out_total
        );
        let _ = writeln!(
            out,
            "# HELP spyd_http_requests_total HTTP API requests served.\n\
             # TYPE spyd_http_requests_total counter\n\
             spyd_http_requests_total {}",
            snapshot.http_requests_total
        );
        let _ = writeln!(
            out,
            "# HELP spyd_http_requests_failed_total HTTP API requests that returned an error.\n\
             # TYPE spyd_http_requests_failed_total counter\n\
             spyd_http_requests_failed_total {}",
            snapshot.http_requests_failed_total
        );
        let _ = writeln!(
            out,
            "# HELP spyd_grpc_requests_total gRPC calls served.\n\
             # TYPE spyd_grpc_requests_total counter\n\
             spyd_grpc_requests_total {}",
            snapshot.grpc_requests_total
        );
        let _ = writeln!(
            out,
            "# HELP spyd_grpc_requests_failed_total gRPC calls that returned a non-OK status.\n\
             # TYPE spyd_grpc_requests_failed_total counter\n\
             spyd_grpc_requests_failed_total {}",
            snapshot.grpc_requests_failed_total
        );
        let _ = writeln!(
            out,
            "# HELP spyd_prepared_created_total Prepared statements created.\n\
             # TYPE spyd_prepared_created_total counter\n\
             spyd_prepared_created_total {}",
            snapshot.prepared_created_total
        );
        let _ = writeln!(
            out,
            "# HELP spyd_prepared_hits_total Prepared executions that reused a cached statement.\n\
             # TYPE spyd_prepared_hits_total counter\n\
             spyd_prepared_hits_total {}",
            snapshot.prepared_hits_total
        );
        let _ = writeln!(
            out,
            "# HELP spyd_prepared_expired_total Prepared executions refused after plan expiry.\n\
             # TYPE spyd_prepared_expired_total counter\n\
             spyd_prepared_expired_total {}",
            snapshot.prepared_expired_total
        );
        let _ = writeln!(
            out,
            "# HELP spyd_prepared_missed_total Prepared executions with a missing or foreign identifier.\n\
             # TYPE spyd_prepared_missed_total counter\n\
             spyd_prepared_missed_total {}",
            snapshot.prepared_missed_total
        );
        let _ = writeln!(
            out,
            "# HELP spyd_query_latency_seconds Query execution latency.\n\
             # TYPE spyd_query_latency_seconds histogram"
        );
        for (index, bound) in LATENCY_BUCKETS_MICROS.iter().enumerate() {
            let cumulative = snapshot.query_latency_buckets[index];
            let _ = writeln!(
                out,
                "spyd_query_latency_seconds_bucket{{le=\"{}\"}} {}",
                format_seconds(*bound),
                cumulative
            );
        }
        let _ = writeln!(
            out,
            "spyd_query_latency_seconds_bucket{{le=\"+Inf\"}} {}",
            snapshot.query_latency_count
        );
        let _ = writeln!(
            out,
            "spyd_query_latency_seconds_sum {}",
            snapshot.query_latency_sum_micros as f64 / 1_000_000.0
        );
        let _ = writeln!(
            out,
            "spyd_query_latency_seconds_count {}",
            snapshot.query_latency_count
        );
        out
    }
}

/// Prometheus exposition for a replica follower's replication lag, failure
/// count, circuit-breaker state, and catch-up mode counters.
pub(crate) fn format_follower_metrics(status: &spyd_query::FollowerStatus) -> String {
    let mut out = String::new();
    let lag = status.target_lsn.saturating_sub(status.applied_lsn);
    let _ = writeln!(
        out,
        "# HELP spyd_replica_applied_lsn Last primary WAL LSN applied by this replica.\n\
         # TYPE spyd_replica_applied_lsn gauge\n\
         spyd_replica_applied_lsn {}",
        status.applied_lsn
    );
    let _ = writeln!(
        out,
        "# HELP spyd_replica_target_lsn Latest primary WAL LSN observed in the archive.\n\
         # TYPE spyd_replica_target_lsn gauge\n\
         spyd_replica_target_lsn {}",
        status.target_lsn
    );
    let _ = writeln!(
        out,
        "# HELP spyd_replica_lag_lsn Primary WAL LSNs not yet applied by this replica.\n\
         # TYPE spyd_replica_lag_lsn gauge\n\
         spyd_replica_lag_lsn {lag}"
    );
    let _ = writeln!(
        out,
        "# HELP spyd_replica_stalled Whether the replica follower circuit breaker has tripped (1 = stalled, 0 = healthy).\n\
         # TYPE spyd_replica_stalled gauge\n\
         spyd_replica_stalled {}",
        u8::from(status.stalled)
    );
    let _ = writeln!(
        out,
        "# HELP spyd_replica_consecutive_failures Consecutive catch-up failures since the last success.\n\
         # TYPE spyd_replica_consecutive_failures gauge\n\
         spyd_replica_consecutive_failures {}",
        status.consecutive_failures
    );
    let _ = writeln!(
        out,
        "# HELP spyd_replica_incremental_applies_total Catch-up iterations applied incrementally from WAL.\n\
         # TYPE spyd_replica_incremental_applies_total counter\n\
         spyd_replica_incremental_applies_total {}",
        status.incremental_applies
    );
    let _ = writeln!(
        out,
        "# HELP spyd_replica_incremental_records_total Primary WAL records applied incrementally.\n\
         # TYPE spyd_replica_incremental_records_total counter\n\
         spyd_replica_incremental_records_total {}",
        status.incremental_records_applied
    );
    let _ = writeln!(
        out,
        "# HELP spyd_replica_full_rebuilds_total Catch-up iterations that required a full base+WAL rebuild.\n\
         # TYPE spyd_replica_full_rebuilds_total counter\n\
         spyd_replica_full_rebuilds_total {}",
        status.full_rebuilds
    );
    out
}

/// The balancer's cluster state, as a Prometheus exposition.
///
/// A balancer sits in front of several servers, so its own counters are not a
/// cluster view by themselves: what a reader needs is one series per backend,
/// which is what this writes. Every series carries the backend's name as a
/// label, so a query can ask which replica is unhealthy rather than only
/// whether some replica is.
///
/// This is deliberately separate from the server's own exposition: a server
/// knows its process, a balancer knows the cluster, and a deployment that runs
/// both scrapes two endpoints.
pub fn balancer_exposition(state: &crate::balancer::BalancerState) -> String {
    let mut out = String::new();
    let _ = writeln!(
        out,
        "# HELP spyd_balancer_clients_total Clients accepted by the balancer.\n\
         # TYPE spyd_balancer_clients_total counter\n\
         spyd_balancer_clients_total {}",
        state.accepted
    );
    let _ = writeln!(
        out,
        "# HELP spyd_balancer_failed_connections_total Clients no backend could serve.\n\
         # TYPE spyd_balancer_failed_connections_total counter\n\
         spyd_balancer_failed_connections_total {}",
        state.failed_connections
    );
    let _ = writeln!(
        out,
        "# HELP spyd_backend_healthy Whether the last health check reached the backend.\n\
         # TYPE spyd_backend_healthy gauge"
    );
    for backend in &state.backends {
        let _ = writeln!(
            out,
            "spyd_backend_healthy{{backend=\"{}\",address=\"{}\"}} {}",
            escape_label(&backend.name),
            escape_label(&backend.address),
            u8::from(backend.healthy)
        );
    }
    let _ = writeln!(
        out,
        "# HELP spyd_backend_connections Connections the balancer holds to a backend.\n\
         # TYPE spyd_backend_connections gauge"
    );
    for backend in &state.backends {
        let _ = writeln!(
            out,
            "spyd_backend_connections{{backend=\"{}\"}} {}",
            escape_label(&backend.name),
            backend.connections
        );
    }
    let _ = writeln!(
        out,
        "# HELP spyd_backend_clients_total Clients a backend was chosen for.\n\
         # TYPE spyd_backend_clients_total counter"
    );
    for backend in &state.backends {
        let _ = writeln!(
            out,
            "spyd_backend_clients_total{{backend=\"{}\"}} {}",
            escape_label(&backend.name),
            backend.chosen
        );
    }
    let _ = writeln!(
        out,
        "# HELP spyd_backend_health_failures_total Health checks that failed.\n\
         # TYPE spyd_backend_health_failures_total counter"
    );
    for backend in &state.backends {
        let _ = writeln!(
            out,
            "spyd_backend_health_failures_total{{backend=\"{}\"}} {}",
            escape_label(&backend.name),
            backend.health_failures
        );
    }
    let _ = writeln!(
        out,
        "# HELP spyd_backend_weight Configured weight of a backend.\n\
         # TYPE spyd_backend_weight gauge"
    );
    for backend in &state.backends {
        let _ = writeln!(
            out,
            "spyd_backend_weight{{backend=\"{}\"}} {}",
            escape_label(&backend.name),
            backend.weight
        );
    }
    out
}

/// A label value with the three characters Prometheus requires escaped.
fn escape_label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

fn format_seconds(micros: u64) -> String {
    let seconds = micros as f64 / 1_000_000.0;
    if seconds.fract() == 0.0 {
        format!("{seconds:.0}")
    } else {
        format!("{seconds:.3}")
    }
}

#[cfg(test)]
mod balancer_tests {
    use super::*;
    use crate::balancer::{BackendState, BalancerState};
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    fn state() -> BalancerState {
        BalancerState {
            address: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 5433),
            backends: vec![
                BackendState {
                    name: "one".to_owned(),
                    address: "10.0.0.1:5433".to_owned(),
                    weight: 2,
                    healthy: true,
                    connections: 3,
                    chosen: 11,
                    health_failures: 0,
                },
                BackendState {
                    name: "two".to_owned(),
                    address: "10.0.0.2:5433".to_owned(),
                    weight: 1,
                    healthy: false,
                    connections: 0,
                    chosen: 4,
                    health_failures: 7,
                },
            ],
            accepted: 15,
            failed_connections: 2,
        }
    }

    #[test]
    fn every_backend_is_a_series_with_its_name() {
        let text = balancer_exposition(&state());
        // A reader has to be able to ask about one backend, not only the set.
        assert!(text.contains("spyd_backend_healthy{backend=\"one\",address=\"10.0.0.1:5433\"} 1"));
        assert!(text.contains("spyd_backend_healthy{backend=\"two\",address=\"10.0.0.2:5433\"} 0"));
        assert!(text.contains("spyd_backend_connections{backend=\"one\"} 3"));
        assert!(text.contains("spyd_backend_clients_total{backend=\"two\"} 4"));
        assert!(text.contains("spyd_backend_health_failures_total{backend=\"two\"} 7"));
        assert!(text.contains("spyd_backend_weight{backend=\"one\"} 2"));
        assert!(text.contains("spyd_balancer_clients_total 15"));
        assert!(text.contains("spyd_balancer_failed_connections_total 2"));
    }

    #[test]
    fn every_series_has_a_type_line() {
        let text = balancer_exposition(&state());
        for name in [
            "spyd_balancer_clients_total",
            "spyd_balancer_failed_connections_total",
            "spyd_backend_healthy",
            "spyd_backend_connections",
            "spyd_backend_clients_total",
            "spyd_backend_health_failures_total",
            "spyd_backend_weight",
        ] {
            assert!(
                text.contains(&format!("# TYPE {name} ")),
                "{name} has no TYPE line:\n{text}"
            );
        }
    }

    #[test]
    fn a_label_value_cannot_break_the_exposition() {
        // A backend name comes from configuration, so it is not trusted to be
        // free of the characters that would end a label or a line.
        let mut state = state();
        state.backends[0].name = "wei\"rd\\name".to_owned();
        let text = balancer_exposition(&state);
        // A raw literal would express these backslashes verbatim; the
        // exposition holds one escaped quote and one doubled backslash, so the
        // expectation is written the same way the output is.
        let expected = "spyd_backend_connections{backend=\"wei\\\"rd\\\\name\"} 3";
        assert!(text.contains(expected), "{text}");
    }

    #[test]
    fn a_balancer_with_no_backends_still_names_its_own_counters() {
        let mut state = state();
        state.backends.clear();
        let text = balancer_exposition(&state);
        assert!(text.contains("spyd_balancer_clients_total 15"));
        assert!(!text.contains("spyd_backend_connections{"));
    }
}
