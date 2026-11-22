package dev.sonicdb;

import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/** Counters and a fixed-bucket latency histogram for one client. */
public final class SonicMetrics {
    private static final long[] BOUNDS = {
        1_000, 5_000, 10_000, 50_000, 100_000, 500_000, 1_000_000, 5_000_000
    };

    private final LongAdder requests = new LongAdder();
    private final LongAdder failures = new LongAdder();
    private final LongAdder completed = new LongAdder();
    private final AtomicLong inFlight = new AtomicLong();
    private final LongAdder latencyCount = new LongAdder();
    private final LongAdder latencySum = new LongAdder();
    private final LongAdder retries = new LongAdder();
    private final LongAdder[] buckets = new LongAdder[BOUNDS.length];

    SonicMetrics() {
        for (int index = 0; index < buckets.length; index++) {
            buckets[index] = new LongAdder();
        }
    }

    long started() {
        requests.increment();
        inFlight.incrementAndGet();
        return System.nanoTime();
    }

    void finished(long startedNanos, boolean failed) {
        inFlight.decrementAndGet();
        completed.increment();
        if (failed) {
            failures.increment();
        }
        long micros = Math.max(0, (System.nanoTime() - startedNanos) / 1_000L);
        latencyCount.increment();
        latencySum.add(micros);
        for (int index = 0; index < BOUNDS.length; index++) {
            if (micros <= BOUNDS[index]) {
                buckets[index].increment();
            }
        }
    }

    void retry() {
        retries.increment();
    }

    public Snapshot snapshot() {
        long[] copy = new long[BOUNDS.length];
        for (int index = 0; index < BOUNDS.length; index++) {
            copy[index] = buckets[index].sum();
        }
        return new Snapshot(
                requests.sum(),
                failures.sum(),
                inFlight.get(),
                completed.sum(),
                latencyCount.sum(),
                latencySum.sum(),
                retries.sum(),
                copy);
    }

    /** A point-in-time view. Buckets are cumulative, in microseconds. */
    public record Snapshot(
            long requests,
            long failures,
            long inFlight,
            long completed,
            long latencyCount,
            long latencySumMicros,
            long retries,
            long[] buckets) {
        public double averageMillis() {
            return latencyCount == 0 ? 0.0 : (latencySumMicros / 1000.0) / latencyCount;
        }

        @Override
        public String toString() {
            return "SonicMetrics(requests=" + requests
                    + ", completed=" + completed
                    + ", failures=" + failures
                    + ", retries=" + retries
                    + ", inFlight=" + inFlight
                    + ", averageMs=" + String.format(java.util.Locale.ROOT, "%.3f", averageMillis())
                    + ")";
        }
    }
}
