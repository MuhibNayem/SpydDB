package dev.sonicdb;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

/**
 * A small end-to-end benchmark. It measures the client plus the HTTP server,
 * not a synthetic loop.
 *
 * <pre>
 * SONIC_URL=https://localhost:8080 SONIC_TOKEN=... SONIC_CA=../../docker/tls/ca.crt \
 * BENCH_QUERIES=5000 BENCH_CONCURRENCY=8 \
 * mvn -q exec:java -Dexec.mainClass=dev.sonicdb.SonicBenchmark
 * </pre>
 */
public final class SonicBenchmark {
    private SonicBenchmark() {}

    public static void main(String[] args) throws Exception {
        String url = require("SONIC_URL");
        String token = require("SONIC_TOKEN");
        String sonicql = System.getenv().getOrDefault("BENCH_SQL", "demo | count");
        boolean preparedMode = Boolean.parseBoolean(
                System.getenv().getOrDefault("BENCH_PREPARED", "false"));
        int queries = Integer.parseInt(System.getenv().getOrDefault("BENCH_QUERIES", "5000"));
        int concurrency = Integer.parseInt(System.getenv().getOrDefault("BENCH_CONCURRENCY", "8"));
        if (queries < 1 || concurrency < 1) {
            throw new IllegalArgumentException("BENCH_QUERIES and BENCH_CONCURRENCY must be positive");
        }
        SonicClient.Builder builder = SonicClient.builder()
                .endpoint(url)
                .token(token)
                .maxConcurrency(concurrency)
                .requestTimeout(Duration.ofSeconds(30));
        String ca = System.getenv("SONIC_CA");
        if (ca != null && !ca.isBlank()) {
            builder.ca(Path.of(ca));
        }
        try (SonicClient client = builder.build()) {
            SonicPreparedStatement prepared = preparedMode ? client.prepare(sonicql) : null;
            ExecutorService pool = Executors.newFixedThreadPool(concurrency);
            int warmupPerWorker = Math.max(500, queries / concurrency / 4);
            List<Future<?>> warmups = new ArrayList<>();
            for (int worker = 0; worker < concurrency; worker++) {
                warmups.add(pool.submit(() -> {
                    for (int index = 0; index < warmupPerWorker; index++) {
                        if (prepared == null) {
                            client.query(sonicql);
                        } else {
                            prepared.execute();
                        }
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
                        if (prepared == null) {
                            client.query(sonicql);
                        } else {
                            prepared.execute();
                        }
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
                    preparedMode ? "prepared" : "text",
                    all.length,
                    concurrency,
                    seconds,
                    all.length / seconds);
            for (double percentile : new double[] {0.50, 0.95, 0.99, 0.999}) {
                int index = (int) Math.min(all.length - 1, Math.floor(percentile * all.length));
                System.out.printf(
                        "p%.1f=%.3fms%n", percentile * 100.0, all[index] / 1_000_000.0);
            }
            if (prepared != null) {
                prepared.close();
            }
            System.out.println(client.metrics());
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
