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
const LATENCY_BUCKETS_MICROS: [u64; 8] = [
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
            "# HELP sonic_connections_total Connections accepted since start.\n\
             # TYPE sonic_connections_total counter\n\
             sonic_connections_total {}",
            snapshot.connections_total
        );
        let _ = writeln!(
            out,
            "# HELP sonic_active_connections Open client connections.\n\
             # TYPE sonic_active_connections gauge\n\
             sonic_active_connections {}",
            snapshot.active_connections
        );
        let _ = writeln!(
            out,
            "# HELP sonic_authentication_failures_total Rejected authentication attempts.\n\
             # TYPE sonic_authentication_failures_total counter\n\
             sonic_authentication_failures_total {}",
            snapshot.authentication_failures_total
        );
        let _ = writeln!(
            out,
            "# HELP sonic_frames_rejected_total Frames refused for size, checksum, or framing.\n\
             # TYPE sonic_frames_rejected_total counter\n\
             sonic_frames_rejected_total {}",
            snapshot.frames_rejected_total
        );
        let _ = writeln!(
            out,
            "# HELP sonic_queries_total Statements executed.\n\
             # TYPE sonic_queries_total counter\n\
             sonic_queries_total {}",
            snapshot.queries_total
        );
        let _ = writeln!(
            out,
            "# HELP sonic_queries_failed_total Statements that returned an error.\n\
             # TYPE sonic_queries_failed_total counter\n\
             sonic_queries_failed_total {}",
            snapshot.queries_failed_total
        );
        let _ = writeln!(
            out,
            "# HELP sonic_queries_cancelled_total Statements stopped by cancellation.\n\
             # TYPE sonic_queries_cancelled_total counter\n\
             sonic_queries_cancelled_total {}",
            snapshot.queries_cancelled_total
        );
        let _ = writeln!(
            out,
            "# HELP sonic_bytes_in_total Frame bytes read.\n\
             # TYPE sonic_bytes_in_total counter\n\
             sonic_bytes_in_total {}",
            snapshot.bytes_in_total
        );
        let _ = writeln!(
            out,
            "# HELP sonic_bytes_out_total Frame bytes written.\n\
             # TYPE sonic_bytes_out_total counter\n\
             sonic_bytes_out_total {}",
            snapshot.bytes_out_total
        );
        let _ = writeln!(
            out,
            "# HELP sonic_query_latency_seconds Query execution latency.\n\
             # TYPE sonic_query_latency_seconds histogram"
        );
        for (index, bound) in LATENCY_BUCKETS_MICROS.iter().enumerate() {
            let cumulative = snapshot.query_latency_buckets[index];
            let _ = writeln!(
                out,
                "sonic_query_latency_seconds_bucket{{le=\"{}\"}} {}",
                format_seconds(*bound),
                cumulative
            );
        }
        let _ = writeln!(
            out,
            "sonic_query_latency_seconds_bucket{{le=\"+Inf\"}} {}",
            snapshot.query_latency_count
        );
        let _ = writeln!(
            out,
            "sonic_query_latency_seconds_sum {}",
            snapshot.query_latency_sum_micros as f64 / 1_000_000.0
        );
        let _ = writeln!(
            out,
            "sonic_query_latency_seconds_count {}",
            snapshot.query_latency_count
        );
        out
    }
}

fn format_seconds(micros: u64) -> String {
    let seconds = micros as f64 / 1_000_000.0;
    if seconds.fract() == 0.0 {
        format!("{seconds:.0}")
    } else {
        format!("{seconds:.3}")
    }
}
