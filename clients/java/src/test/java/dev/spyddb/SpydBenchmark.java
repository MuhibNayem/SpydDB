package dev.spyddb;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/**
 * End-to-end latency and throughput benchmark for SpydDB native transports ({@code spydwire://}
 * SPD2 binary and {@code https://} JSON).
 *
 * <pre>
 * SPYD_URL=spydwire://localhost:5433 SPYD_TOKEN=... SPYD_CA=../../examples/spyd-tasks-app/spyd/tls/ca.crt \
 * BENCH_SQL="bench_probe | where id == 42 | pick id, name, score" BENCH_PREPARED=true \
 * BENCH_QUERIES=4000 BENCH_CONCURRENCY=8 \
 * mvn -q test-compile exec:java -Dexec.mainClass=dev.spyddb.SpydBenchmark
 * </pre>
 */
public final class SpydBenchmark {
    private SpydBenchmark() {}

    public static void main(String[] args) throws Exception {
        String url = require("SPYD_URL");
        String token = require("SPYD_TOKEN");
        String spydql = System.getenv().getOrDefault("BENCH_SQL", "demo | count");
        boolean preparedMode = Boolean.parseBoolean(
                System.getenv().getOrDefault("BENCH_PREPARED", "false"));
        int queries = Integer.parseInt(System.getenv().getOrDefault("BENCH_QUERIES", "5000"));
        int concurrency = Integer.parseInt(System.getenv().getOrDefault("BENCH_CONCURRENCY", "8"));
        if (queries < 1 || concurrency < 1) {
            throw new IllegalArgumentException("BENCH_QUERIES and BENCH_CONCURRENCY must be positive");
        }
        String ca = System.getenv("SPYD_CA");
        if (url.startsWith("spydwire://") || url.startsWith("spyddb://")) {
            runWire(url, token, ca, spydql, preparedMode, queries, concurrency);
        } else {
            runHttp(url, token, ca, spydql, preparedMode, queries, concurrency);
        }
    }

    private static void runWire(
            String url,
            String token,
            String ca,
            String spydql,
            boolean preparedMode,
            int queries,
            int concurrency)
            throws Exception {
        SpydWireClient.Builder builder = SpydWireClient.parseUri(url)
                .token(token)
                .maxPoolSize(Math.max(concurrency * 2, 16))
                .maxIdleSize(Math.max(concurrency * 2, 16))
                .requestTimeout(Duration.ofSeconds(30));
        if (ca != null && !ca.isBlank()) {
            builder.ca(Path.of(ca));
        }
        String serverName = System.getenv("SPYD_SERVER_NAME");
        if (serverName != null && !serverName.isBlank()) {
            builder.serverName(serverName);
        }
        try (SpydWireClient client = builder.build()) {
            SpydWireClient.PreparedHandle prepared = preparedMode ? client.prepare(spydql) : null;
            runPoolLoop(
                    preparedMode ? "wire-spd2-prepared" : "wire-spd2-text",
                    queries,
                    concurrency,
                    () -> {
                        if (prepared == null) {
                            client.query(spydql);
                        } else {
                            prepared.query();
                        }
                    });
            if (prepared != null) {
                prepared.close();
            }
            System.out.println(client.metrics());
        }
    }

    private static void runHttp(
            String url,
            String token,
            String ca,
            String spydql,
            boolean preparedMode,
            int queries,
            int concurrency)
            throws Exception {
        SpydClient.Builder builder = SpydClient.builder()
                .endpoint(url)
                .token(token)
                .maxConcurrency(concurrency)
                .requestTimeout(Duration.ofSeconds(30));
        if (ca != null && !ca.isBlank()) {
            builder.ca(Path.of(ca));
        }
        try (SpydClient client = builder.build()) {
            SpydPreparedStatement prepared = preparedMode ? client.prepare(spydql) : null;
            runPoolLoop(
                    preparedMode ? "http-prepared" : "http-text",
                    queries,
                    concurrency,
                    () -> {
                        if (prepared == null) {
                            client.query(spydql);
                        } else {
                            prepared.execute();
                        }
                    });
            if (prepared != null) {
                prepared.close();
            }
            System.out.println(client.metrics());
        }
    }

    private static void runPoolLoop(
            String label, int queries, int concurrency, Runnable action) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(concurrency);
        int warmupPerWorker = Math.max(250, queries / concurrency / 4);
        List<Future<?>> warmups = new ArrayList<>();
        for (int worker = 0; worker < concurrency; worker++) {
            warmups.add(pool.submit(() -> {
                for (int index = 0; index < warmupPerWorker; index++) {
                    action.run();
                }
                return null;
            }));
        }
        for (Future<?> warmup : warmups) {
            warmup.get();
        }
        List<Future<long[]>> futures = new ArrayList<>();
        int perWorker = Math.max(1, queries / concurrency);
        long start = System.nanoTime();
        for (int worker = 0; worker < concurrency; worker++) {
            futures.add(pool.submit(() -> {
                long[] latencies = new long[perWorker];
                for (int index = 0; index < perWorker; index++) {
                    long began = System.nanoTime();
                    action.run();
                    latencies[index] = System.nanoTime() - began;
                }
                return latencies;
            }));
        }
        long[] all = new long[perWorker * concurrency];
        int position = 0;
        for (Future<long[]> future : futures) {
            for (long latency : future.get()) {
                all[position++] = latency;
            }
        }
        long elapsed = System.nanoTime() - start;
        pool.shutdown();
        Arrays.sort(all);
        double seconds = elapsed / 1_000_000_000.0;
        System.out.printf(
                "mode=%s queries=%d concurrency=%d elapsed=%.3fs throughput=%.0f/s%n",
                label,
                all.length,
                concurrency,
                seconds,
                all.length / seconds);
        for (double percentile : new double[] {0.50, 0.95, 0.99, 0.999}) {
            int index = (int) Math.min(all.length - 1, Math.floor(percentile * all.length));
            System.out.printf("p%.1f=%.3fms%n", percentile * 100.0, all[index] / 1_000_000.0);
        }
    }

    private static String require(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " is required");
        }
        return value;
    }
}
