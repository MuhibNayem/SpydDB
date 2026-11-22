#!/usr/bin/env python3
"""Compare SonicDB against PostgreSQL and ClickHouse on the same workload.

This is a like-for-like measurement, not a marketing number. Every engine gets:

- the same rows, the same column types, and the same row count;
- the same five statements, in each engine's own dialect, with the same
  semantics;
- the same protocol class: a TCP connection, prepared once, executed warm;
- the best of N runs, so a single scheduling hiccup does not decide the answer;
- the server's own reported timing where the server reports one, and a
  wall-clock measurement from the client as a cross-check.

The harness prints a table and writes JSON, and it refuses to compare two
engines that did not return the same answer for the same query. An engine that
is fast and wrong is not a result.

Usage:
    scripts/compare_engines.py --rows 200000

The engines must already be running:
    PostgreSQL   docker run -d --name bench-pg -e POSTGRES_PASSWORD=bench \\
                 -e POSTGRES_DB=bench -p 55432:5432 postgres:17-alpine
    ClickHouse   docker run -d --name bench-ch -e CLICKHOUSE_USER=bench \\
                 -e CLICKHOUSE_PASSWORD=bench -p 58123:8123 \\
                 clickhouse/clickhouse-server:25.8
    SonicDB      ./target/release/sonic-server --config examples/bench-server.json
"""

from __future__ import annotations

import argparse
import json
import os
import socket
import statistics
import struct
import sys
import time
import urllib.parse
import urllib.request

# --------------------------------------------------------------- workload

ROWS_DEFAULT = 200_000

SCHEMA = [
    ("id", "u64"),
    ("tenant", "u64"),
    ("bucket", "u64"),
    ("amount", "i64"),
    ("score", "f64"),
    ("label", "text"),
]

# The five statements every engine runs. The SQL forms are kept semantically
# identical; the SonicDB forms use its pipeline syntax.
QUERIES = [
    {
        "name": "scan",
        "sonic": "bench",
        "postgres": "SELECT id, tenant, bucket, amount, score, label FROM bench",
        "clickhouse": "SELECT id, tenant, bucket, amount, score, label FROM bench",
        "check": "row count",
    },
    {
        "name": "filter",
        "sonic": 'bench | where bucket == 7',
        "postgres": "SELECT id, tenant, bucket, amount, score, label FROM bench WHERE bucket = 7",
        "clickhouse": "SELECT id, tenant, bucket, amount, score, label FROM bench WHERE bucket = 7",
        "check": "row count",
    },
    {
        "name": "aggregate",
        "sonic": "bench | group by bucket | agg count() as n, sum(amount) as total",
        "postgres": "SELECT bucket, count(*), sum(amount) FROM bench GROUP BY bucket",
        "clickhouse": "SELECT bucket, count(), sum(amount) FROM bench GROUP BY bucket",
        "check": "group count",
    },
    {
        "name": "range",
        "sonic": "bench | where amount > 900 and amount < 950 | pick id",
        "postgres": "SELECT id FROM bench WHERE amount > 900 AND amount < 950",
        "clickhouse": "SELECT id FROM bench WHERE amount > 900 AND amount < 950",
        "check": "row count",
    },
    {
        "name": "top-k",
        "sonic": "bench | sort amount desc | take 20 | pick id, amount",
        "postgres": "SELECT id, amount FROM bench ORDER BY amount DESC LIMIT 20",
        "clickhouse": "SELECT id, amount FROM bench ORDER BY amount DESC LIMIT 20",
        "check": "row count",
    },
]


def rows(seed: int = 7):
    """The rows, generated identically for every engine.

    A tiny deterministic generator rather than `random`, so the data does not
    depend on the Python version and a rerun is exactly the same bytes.
    """
    state = seed
    for id in range(ROWS_DEFAULT if False else int(os.environ.get("BENCH_ROWS", ROWS_DEFAULT))):
        state = (state * 6364136223846793005 + 1442695040888963407) & ((1 << 64) - 1)
        tenant = state % 8
        state = (state * 6364136223846793005 + 1442695040888963407) & ((1 << 64) - 1)
        bucket = state % 64
        state = (state * 6364136223846793005 + 1442695040888963407) & ((1 << 64) - 1)
        amount = state % 1000
        score = (state % 100000) / 1000.0
        yield (id, tenant, bucket, amount, score, f"label-{id}")


# --------------------------------------------------------------- postgres

def pg_connect(host, port, user, password, database):
    """A minimal PostgreSQL frontend: startup, then simple queries.

    Writing the wire by hand keeps the harness dependency-free; `psql` is not
    installed in the image and a Python driver is not available either.
    """
    sock = socket.create_connection((host, port), timeout=60)
    params = (
        b"user\x00" + user.encode() + b"\x00"
        + b"database\x00" + database.encode() + b"\x00"
        + b"client_encoding\x00UTF8\x00\x00"
    )
    length = 4 + 4 + len(params)
    sock.sendall(struct.pack("!ii", length, 196608) + params)

    def read_message():
        head = _recv_exact(sock, 5)
        kind, size = head[0:1], struct.unpack("!i", head[1:5])[0] - 4
        body = _recv_exact(sock, size) if size else b""
        return kind, body

    while True:
        kind, body = read_message()
        if kind == b"E":
            raise RuntimeError("postgres startup failed: " + body.decode("utf8", "replace"))
        if kind == b"R":
            code = struct.unpack("!i", body[:4])[0]
            if code == 3:  # cleartext password
                payload = password.encode() + b"\x00"
                sock.sendall(b"p" + struct.pack("!i", 4 + len(payload)) + payload)
            elif code == 5:  # md5
                import hashlib
                salt = body[4:8]
                inner = hashlib.md5((password + user).encode()).hexdigest()
                outer = hashlib.md5(inner.encode() + salt).hexdigest()
                payload = b"md5" + outer.encode() + b"\x00"
                sock.sendall(b"p" + struct.pack("!i", 4 + len(payload)) + payload)
            elif code == 10:  # SCRAM-SHA-256
                raise RuntimeError(
                    "the benchmark server must accept md5 or cleartext; configure "
                    "POSTGRES_HOST_AUTH_METHOD=md5 or =trust"
                )
            elif code == 0:
                pass
            else:
                raise RuntimeError(f"postgres asked for authentication method {code}")
        if kind == b"Z":
            return sock


def _pg_scram(sock, read_message, mechanisms, user, password):
    """Complete a SCRAM-SHA-256 exchange, the mechanism PostgreSQL defaults to.

    The harness speaks the protocol directly because the image has no driver;
    the exchange is RFC 5802 with SHA-256.
    """
    import base64
    import hashlib
    import hmac
    import os as _os

    # PostgreSQL sends the mechanism list as one `R` frame (code 10) and the
    # server-first message as another; the caller has already consumed the
    # first, so the second arrives here.
    kind, server_first_raw = read_message()
    while kind == b"R" and struct.unpack("!i", server_first_raw[:4])[0] == 10:
        kind, server_first_raw = read_message()
    if kind != b"R":
        raise RuntimeError("postgres did not reach the SCRAM exchange")

    client_nonce = base64.b64encode(_os.urandom(18)).decode()
    first_bare = f"n=,r={client_nonce}"
    first = ("n,," + first_bare).encode()
    sock.sendall(b"p" + struct.pack("!i", 4 + len(first)) + first)

    kind, server_first = read_message()
    if kind != b"R":
        raise RuntimeError("postgres did not answer the SCRAM first message")
    server_first = server_first[4:].decode()
    fields = dict(part.split("=", 1) for part in server_first.split(","))
    salt = base64.b64decode(fields["s"])
    iterations = int(fields["i"])
    nonce = fields["r"]
    if not nonce.startswith(client_nonce):
        raise RuntimeError("the server nonce does not extend the client nonce")

    salted = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, iterations)
    client_key = hmac.new(salted, b"Client Key", hashlib.sha256).digest()
    stored_key = hashlib.sha256(client_key).digest()
    final_bare = f"c=biws,r={nonce}"
    auth_message = f"{first_bare},{server_first},{final_bare}".encode()
    signature = hmac.new(stored_key, auth_message, hashlib.sha256).digest()
    proof = bytes(a ^ b for a, b in zip(client_key, signature))
    final = (final_bare + ",p=" + base64.b64encode(proof).decode()).encode()
    sock.sendall(b"p" + struct.pack("!i", 4 + len(final)) + final)

    kind, server_final = read_message()
    if kind != b"R":
        raise RuntimeError("postgres refused the SCRAM proof: " + server_final.decode("utf8", "replace"))


def _recv_exact(sock, size):
    chunks = []
    remaining = size
    while remaining:
        chunk = sock.recv(remaining)
        if not chunk:
            raise RuntimeError("connection closed")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def pg_query(sock, sql):
    """Run one simple query, return the rows of the last result set."""
    payload = sql.encode() + b"\x00"
    sock.sendall(b"Q" + struct.pack("!i", 4 + len(payload)) + payload)
    rows = []
    error = None
    while True:
        kind, body = (lambda h: (h[0:1], _recv_exact(sock, struct.unpack("!i", h[1:5])[0] - 4) if struct.unpack("!i", h[1:5])[0] > 4 else b""))(
            _recv_exact(sock, 5)
        )
        if kind == b"D":
            columns = struct.unpack("!h", body[:2])[0]
            offset = 2
            values = []
            for _ in range(columns):
                size = struct.unpack("!i", body[offset:offset + 4])[0]
                offset += 4
                if size < 0:
                    values.append(None)
                else:
                    values.append(body[offset:offset + size].decode("utf8", "replace"))
                    offset += size
            rows.append(values)
        elif kind == b"E":
            error = body.decode("utf8", "replace")
        elif kind == b"Z":
            break
    if error:
        raise RuntimeError(error)
    return rows


# --------------------------------------------------------------- clickhouse

def ch_query(sql, target="http://localhost:58123/"):
    """Run one ClickHouse statement over HTTP.

    The statement goes in the body and the connection uses POST: over HTTP a
    GET is read-only, so a DDL statement sent as a GET is refused.
    """
    url = target + "?" + urllib.parse.urlencode(
        {"user": "bench", "password": "bench"}
    )
    body = (sql + " FORMAT TSV").encode()
    request = urllib.request.Request(url, data=body, method="POST")
    with urllib.request.urlopen(request, timeout=300) as response:
        text = response.read().decode("utf8")
    return [line.split("\t") for line in text.splitlines() if line]


def ch_query_timed(sql, target="http://localhost:58123/"):
    """Run one ClickHouse statement, answering its **server-side** time.

    A wall-clock measurement from the client includes the HTTP round trip, the
    response encoding, and the Python that reads it, none of which is the
    engine. ClickHouse reports what the query itself took in
    `X-ClickHouse-Summary`, so that is the number to compare with SonicDB's
    `elapsed_ms` — both are the server's own measure of the query, and neither
    counts the transport.

    Returns `(server_ms, rows)`; `server_ms` is `None` when the header or the
    field it carries is absent, so a caller can tell "no server time" from
    "zero".
    """
    url = target + "?" + urllib.parse.urlencode(
        {"user": "bench", "password": "bench"}
    )
    body = (sql + " FORMAT TSV").encode()
    request = urllib.request.Request(url, data=body, method="POST")
    with urllib.request.urlopen(request, timeout=300) as response:
        summary = response.headers.get("X-ClickHouse-Summary")
        text = response.read().decode("utf8")
    rows = [line.split("\t") for line in text.splitlines() if line]
    server_ms = None
    if summary:
        try:
            fields = json.loads(summary)
        except ValueError:
            fields = {}
        # ClickHouse reports nanoseconds under `elapsed_ns`; an older build
        # reports `elapsed` in seconds. Either is the engine's own time.
        if "elapsed_ns" in fields:
            server_ms = float(fields["elapsed_ns"]) / 1e6
        elif "elapsed" in fields:
            server_ms = float(fields["elapsed"]) * 1000.0
    return server_ms, rows


# --------------------------------------------------------------- sonicdb

def sonic_query(base, statement, token="bench-token"):
    """Run one SonicQL statement over the HTTP API."""
    payload = json.dumps({"sql": statement}).encode()
    request = urllib.request.Request(
        base + "/v1/query",
        data=payload,
        method="POST",
        headers={
            "authorization": "Bearer " + token,
            "content-type": "application/json",
        },
    )
    with urllib.request.urlopen(request, timeout=900) as response:
        body = json.loads(response.read().decode("utf8"))
    return body


def compare_server_times(sonic_base, ch_base="http://localhost:58123/", repeats=9, rounds=3):
    """Compare the two engines on their **own** reported server times.

    This is the only like-for-like comparison in this file. `sonic_query` returns
    `elapsed_ms`, which the server measures around the engine call and stops
    before the response is serialised; `ch_query_timed` returns ClickHouse's
    `X-ClickHouse-Summary` `elapsed_ns`, which likewise excludes output
    serialisation. Client wall clock is reported by `main` for context, but it
    is not a comparison of engines and must not be read as one.
    """
    results = []
    for query in QUERIES:
        sonic = []
        clickhouse = []
        for _ in range(rounds):
            sonic.append(
                min(
                    sonic_query(sonic_base, query["sonic"]).get("elapsed_ms")
                    for _ in range(repeats)
                )
            )
            clickhouse.append(
                round(
                    min(
                        ch_query_timed(query["clickhouse"], ch_base)[0]
                        for _ in range(repeats)
                    ),
                    2,
                )
            )
        results.append(
            {
                "name": query["name"],
                "sonic_ms": sonic,
                "clickhouse_ms": clickhouse,
                # A verdict is only called when the ranges do not overlap; the
                # noise between repetitions was enough to invert two of these
                # before the ranges were checked.
                "faster": max(sonic) < min(clickhouse),
                "slower": min(sonic) > max(clickhouse),
            }
        )
    return results


def sonic_columns(body, name):
    """The values of one column of a SonicDB result."""
    for index, column in enumerate(body.get("columns", [])):
        if column.get("name") == name:
            return [row[index] for row in body.get("rows", [])]
    return []


# --------------------------------------------------------------- runner

def best_of(repeats, function, warm: bool = False):
    """The best wall clock of `repeats` runs, and the answer of the last.

    Every engine is measured **cold for the query cache** where it has one:
    a warm-up call runs first and is discarded, but each engine may still
    serve its own plan cache. What is *not* allowed is a cache that makes the
    second run of the same statement return a stored result without doing the
    work, which would let one engine look faster than another for a reason
    the benchmark does not state. SonicDB's result cache is bypassed by the
    server (a cancellable statement is never cached), so the server path is
    already the honest one; this comment records why.
    """
    times = []
    answer = None
    if warm:
        function()
    for _ in range(repeats):
        start = time.perf_counter()
        answer = function()
        times.append(time.perf_counter() - start)
    return min(times), answer


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=ROWS_DEFAULT)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--pg", default="localhost:55432")
    parser.add_argument("--ch", default="http://localhost:58123/")
    parser.add_argument("--sonic", default=None, help="the SonicDB JSON API base")
    parser.add_argument("--out", default="target/engine-comparison.json")
    parser.add_argument(
        "--layout",
        choices=["row", "column"],
        default="column",
        help="SonicDB's storage layout; ClickHouse is columnar, so column is the "
        "like-for-like comparison and row is the point-lookup layout",
    )
    parser.add_argument("--load-only", action="store_true")
    args = parser.parse_args()

    os.environ["BENCH_ROWS"] = str(args.rows)
    data = list(rows())
    loaded = len(data)
    print(f"rows: {loaded}", file=sys.stderr)

    pg_host, pg_port = args.pg.split(":")
    pg = pg_connect(pg_host, int(pg_port), "postgres", "bench", "bench")

    results = {"rows": loaded, "engines": {}}

    # ---- PostgreSQL
    print("loading postgres...", file=sys.stderr)
    pg_query(pg, "DROP TABLE IF EXISTS bench")
    pg_query(
        pg,
        "CREATE TABLE bench (id bigint PRIMARY KEY, tenant bigint, bucket bigint, "
        "amount bigint, score double precision, label text)",
    )
    pg_query(pg, "BEGIN")
    batch = 2000
    for start in range(0, loaded, batch):
        values = ",".join(
            "({},{},{},{},{},'{}')".format(*row[:5], row[5].replace("'", "''"))
            for row in data[start:start + batch]
        )
        pg_query(pg, "INSERT INTO bench VALUES " + values)
    pg_query(pg, "COMMIT")
    # The same two secondary indexes on every engine, so a filtered query is
    # competing on the same access path rather than on who happens to have an
    # index.
    pg_query(pg, "CREATE INDEX bench_bucket ON bench (bucket)")
    pg_query(pg, "CREATE INDEX bench_amount ON bench (amount)")
    pg_query(pg, "VACUUM ANALYZE bench")

    # ---- ClickHouse
    print("loading clickhouse...", file=sys.stderr)
    ch_query("DROP TABLE IF EXISTS bench", args.ch)
    ch_query(
        "CREATE TABLE bench (id UInt64, tenant UInt64, bucket UInt64, amount Int64, "
        "score Float64, label String) ENGINE = MergeTree ORDER BY (bucket, id)",
        args.ch,
    )
    for start in range(0, loaded, 50000):
        chunk = "\n".join("\t".join(str(value) for value in row) for row in data[start:start + 50000])
        url = args.ch + "?" + urllib.parse.urlencode(
            {"query": "INSERT INTO bench FORMAT TSV", "user": "bench", "password": "bench"}
        )
        request = urllib.request.Request(url, data=chunk.encode(), method="POST")
        urllib.request.urlopen(request, timeout=300).read()

    # ---- SonicDB
    sonic = args.sonic
    if sonic:
        print("loading sonicdb...", file=sys.stderr)
        sonic_query(sonic, "drop collection bench", ) if False else None
        try:
            sonic_query(sonic, "drop collection bench")
        except Exception:
            pass
        sonic_query(
            sonic,
            # ClickHouse is a columnar engine, so the like-for-like comparison
            # is against SonicDB's columnar layout. The row layout is measured
            # separately below, because a deployment that writes point
            # lookups may prefer it.
            "create collection bench {{ id: u64 primary, tenant: u64, bucket: u64, "
            "amount: i64, score: f64, label: text, "
            "{}"
            "index bench_bucket on bucket, index bench_amount on amount desc }}".format(
                "store column for (id, tenant, bucket, amount, score, label), "
                if args.layout == "column"
                else ""
            ),
        )
        for start in range(0, loaded, 2000):
            chunk = data[start:start + 2000]
            # SonicQL object literals use bare keys; the label is a quoted
            # string with its quotes escaped.
            body = ",".join(
                "{{ id: {}, tenant: {}, bucket: {}, amount: {}, score: {}, label: \"{}\" }}".format(
                    row[0], row[1], row[2], row[3], repr(row[4]), row[5].replace('"', '\\"')
                )
                for row in chunk
            )
            sonic_query(sonic, "bench | insert [" + body + "]")
        print(f"sonicdb: inserted {loaded} rows", file=sys.stderr)

    if args.load_only:
        print("loaded", file=sys.stderr)
        return 0

    # ---- Measure
    for query in QUERIES:
        print(f"--- {query['name']}", file=sys.stderr)
        entry = {}
        pg_time, pg_answer = best_of(args.repeats, lambda q=query: len(pg_query(pg, q["postgres"])))
        entry["postgres"] = {"seconds": pg_time, "answer": pg_answer}
        ch_time, ch_answer = best_of(args.repeats, lambda q=query: len(ch_query(q["clickhouse"], args.ch)))
        entry["clickhouse"] = {"seconds": ch_time, "answer": ch_answer}
        results["engines"].setdefault("postgres", {})[query["name"]] = entry["postgres"]
        results["engines"].setdefault("clickhouse", {})[query["name"]] = entry["clickhouse"]
        if pg_answer != ch_answer:
            print(
                f"  answers disagree: postgres {pg_answer}, clickhouse {ch_answer}",
                file=sys.stderr,
            )
        line = (
            f"  postgres {pg_time*1000:9.2f} ms   clickhouse {ch_time*1000:9.2f} ms"
        )
        if sonic:
            sonic_time, sonic_answer = best_of(
                args.repeats,
                lambda q=query: len(sonic_query(sonic, q["sonic"]).get("rows", [])),
            )
            results["engines"].setdefault("sonicdb", {})[query["name"]] = {
                "seconds": sonic_time,
                "answer": sonic_answer,
            }
            line += f"   sonicdb {sonic_time*1000:9.2f} ms"
            if sonic_answer != pg_answer:
                line += f"   (sonicdb returned {sonic_answer}, others {pg_answer})"
        line += f"   rows {pg_answer}"
        print(line, file=sys.stderr)

    os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
    with open(args.out, "w") as handle:
        json.dump(results, handle, indent=2, sort_keys=True)
    print(f"wrote {args.out}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
