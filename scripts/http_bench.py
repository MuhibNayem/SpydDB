#!/usr/bin/env python3
"""Measure authenticated HTTP point-query throughput for a single server.

The harness seeds one collection, opens one keep-alive HTTP connection per
worker, and measures complete request/response latency. It uses the standard
library only; results are host-specific evidence, not a capacity promise.
"""

import argparse
import http.client
import json
import statistics
import threading
import time
import urllib.parse


def request(connection, token, body):
    started = time.perf_counter_ns()
    connection.request(
        "POST",
        "/v1/query",
        body=json.dumps(body),
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
            "Connection": "keep-alive",
        },
    )
    response = connection.getresponse()
    payload = response.read()
    elapsed = time.perf_counter_ns() - started
    if response.status != 200:
        raise RuntimeError(payload.decode("utf-8", "replace"))
    return elapsed, json.loads(payload)


def prepare(connection, token, collection, rows, chunk):
    request(connection, token, {"sql": f"drop collection if exists {collection}"})
    request(
        connection,
        token,
        {
            "sql": f"create collection {collection} "
            "{ id: u64 primary, value: u64 }"
        },
    )
    for start in range(1, rows + 1, chunk):
        end = min(start + chunk, rows + 1)
        values = ",".join(f"{{ id: {index}, value: {index * 2} }}" for index in range(start, end))
        request(connection, token, {"sql": f"{collection} | insert [{values}]"})


def worker(host, port, token, collection, rows, seconds, results, index):
    connection = http.client.HTTPConnection(host, port, timeout=30)
    # Warm the connection and the session.
    request(connection, token, {"sql": f"{collection} | get id=1 | pick id"})
    latencies = []
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        key = (index * 7919 + len(latencies) * 104729) % rows + 1
        elapsed, _ = request(
            connection,
            token,
            {
                "sql": f"{collection} | get id=$1 | pick id, value",
                "parameters": [{"U64": key}],
            },
        )
        latencies.append(elapsed / 1_000_000.0)
    results[index] = latencies
    connection.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://127.0.0.1:8080")
    parser.add_argument("--token", required=True)
    parser.add_argument("--collection", default="http_bench")
    parser.add_argument("--rows", type=int, default=20_000)
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--seconds", type=float, default=5.0)
    parser.add_argument("--chunk", type=int, default=1_000)
    args = parser.parse_args()

    parsed = urllib.parse.urlsplit(args.url)
    if parsed.scheme != "http" or not parsed.hostname:
        raise SystemExit("--url must be an http://host:port URL")
    host = parsed.hostname
    port = parsed.port or 80
    connection = http.client.HTTPConnection(host, port, timeout=30)
    prepare(connection, args.token, args.collection, args.rows, args.chunk)
    connection.close()

    results = {}
    workers = [
        threading.Thread(
            target=worker,
            args=(
                host,
                port,
                args.token,
                args.collection,
                args.rows,
                args.seconds,
                results,
                index,
            ),
        )
        for index in range(args.threads)
    ]
    started = time.perf_counter()
    for thread in workers:
        thread.start()
    for thread in workers:
        thread.join()
    elapsed = time.perf_counter() - started
    latencies = sorted(value for values in results.values() for value in values)
    if not latencies:
        raise SystemExit("no requests completed")
    total = len(latencies)
    percentile = lambda p: latencies[min(len(latencies) - 1, int(len(latencies) * p))]
    print(
        f"HTTP point-read: rows={args.rows} threads={args.threads} "
        f"seconds={elapsed:.3f} qps={total / elapsed:.1f} "
        f"p50={percentile(0.50):.3f}ms p95={percentile(0.95):.3f}ms "
        f"p99={percentile(0.99):.3f}ms queries={total} "
        f"mean={statistics.mean(latencies):.3f}ms"
    )


if __name__ == "__main__":
    main()
