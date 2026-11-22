#!/usr/bin/env python3
"""A reproducible client-side load harness for the pgwire listener.

It measures point reads, range reads, and aggregates through psycopg with a
warm connection pool. Results are host-specific; this is evidence, not a claim
of cross-engine leadership.
"""

import argparse
import os
import threading
import time

import psycopg

HOST = os.environ.get("SONIC_PG_HOST", "127.0.0.1")
PORT = int(os.environ.get("SONIC_PG_PORT", "5432"))
USER = os.environ.get("SONIC_PG_USER", "admin")
PASSWORD = os.environ.get("SONIC_PG_PASSWORD", "secret")
DATABASE = os.environ.get("SONIC_PG_DATABASE", "sonicdb")
SSLMODE = os.environ.get("SONIC_PG_SSLMODE", "disable")
TABLE = "pgwire_bench"


def connection():
    options = f"host={HOST} port={PORT} user={USER} password={PASSWORD} dbname={DATABASE} sslmode={SSLMODE}"
    if SSLMODE != "disable":
        options += f" sslrootcert={os.environ['SONIC_PG_CA']}"
    return psycopg.connect(options, connect_timeout=10)


def prepare(rows):
    with connection() as conn:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(f"drop table if exists {TABLE}")
            cur.execute(
                f"create table {TABLE} "
                "(id bigint primary key, bucket bigint, value bigint, note text)"
            )
            batch = []
            for index in range(1, rows + 1):
                batch.append((index, index % 100, index * 2, f"note-{index % 37}"))
                if len(batch) == 1000:
                    with conn.cursor() as insert:
                        insert.executemany(
                            f"insert into {TABLE} (id, bucket, value, note) "
                            "values (%s, %s, %s, %s)",
                            batch,
                        )
                    batch.clear()
            if batch:
                with conn.cursor() as insert:
                    insert.executemany(
                        f"insert into {TABLE} (id, bucket, value, note) "
                        "values (%s, %s, %s, %s)",
                        batch,
                    )


def worker(rows, duration, query, index, results):
    end = time.monotonic() + duration
    latencies = []
    count = 0
    with connection() as conn:
        conn.autocommit = True
        with conn.cursor() as cur:
            while time.monotonic() < end:
                parameter = (index * 7919 + count * 104729) % rows + 1
                started = time.perf_counter()
                cur.execute(query, (parameter,))
                cur.fetchall()
                latencies.append((time.perf_counter() - started) * 1000.0)
                count += 1
    results[index] = (count, latencies)


def run(rows, threads, duration, query, label):
    results = {}
    workers = [
        threading.Thread(
            target=worker,
            args=(rows, duration, query, index, results),
        )
        for index in range(threads)
    ]
    started = time.perf_counter()
    for thread in workers:
        thread.start()
    for thread in workers:
        thread.join()
    elapsed = time.perf_counter() - started
    all_latencies = [value for _, values in results.values() for value in values]
    total = sum(count for count, _ in results.values())
    all_latencies.sort()
    p50 = all_latencies[len(all_latencies) // 2] if all_latencies else 0.0
    p95 = all_latencies[int(len(all_latencies) * 0.95)] if all_latencies else 0.0
    print(
        f"{label:18} qps={total / elapsed:10.1f} "
        f"p50={p50:7.3f}ms p95={p95:7.3f}ms "
        f"queries={total} threads={threads}"
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=20_000)
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--seconds", type=float, default=5.0)
    args = parser.parse_args()
    prepare(args.rows)
    queries = {
        "point": f"select id, value from {TABLE} where id = %s",
        "range": f"select count(*) from {TABLE} where value between %s and %s",
        "aggregate": f"select sum(value), min(value), max(value) from {TABLE} where bucket = %s",
    }
    # Warm the listener and the client socket.
    with connection() as conn:
        with conn.cursor() as cur:
            cur.execute(queries["point"], (1,))
            cur.fetchall()
    run(args.rows, args.threads, args.seconds, queries["point"], "point-read")
    # The range and aggregate workers need two / one parameters; use a tiny
    # dedicated loop rather than pretending every query has one placeholder.
    for label, query in [("aggregate", queries["aggregate"]), ("range", queries["range"])]:
        results = {}

        def custom(index):
            end = time.monotonic() + args.seconds
            latencies = []
            count = 0
            with connection() as conn:
                conn.autocommit = True
                with conn.cursor() as cur:
                    while time.monotonic() < end:
                        if label == "range":
                            params = (index * 1000 + 1, index * 1000 + 1000)
                        else:
                            params = (index,)
                        started = time.perf_counter()
                        cur.execute(query, params)
                        cur.fetchall()
                        latencies.append((time.perf_counter() - started) * 1000.0)
                        count += 1
            results[index] = (count, latencies)

        workers = [
            threading.Thread(target=custom, args=(index,))
            for index in range(args.threads)
        ]
        started = time.perf_counter()
        for thread in workers:
            thread.start()
        for thread in workers:
            thread.join()
        elapsed = time.perf_counter() - started
        latencies = sorted(value for _, values in results.values() for value in values)
        total = sum(count for count, _ in results.values())
        print(
            f"{label:18} qps={total / elapsed:10.1f} "
            f"p50={latencies[len(latencies)//2]:7.3f}ms "
            f"p95={latencies[int(len(latencies)*0.95)]:7.3f}ms "
            f"queries={total} threads={args.threads}"
        )
    with connection() as conn:
        conn.autocommit = True
        conn.execute(f"drop table if exists {TABLE}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
