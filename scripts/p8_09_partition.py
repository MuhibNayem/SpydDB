#!/usr/bin/env python3
"""Smoke-tested network-partition harness for SonicWire, pgwire, and HTTP.

A loopback TCP proxy sits in front of a real ``sonic-server`` child. It can
reset/refuse new and active connections or black-hole bytes silently. The
harness checks that an in-flight request fails, that the server survives, and
that a reconnected client reads the same committed rows after the partition is
lifted. It does not require root and does not touch a host firewall.
"""

from __future__ import annotations

import argparse
import socket
import sys
import time
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

import p8_09_common as common


def query_http(server: common.ServerProcess, sql: str) -> dict[str, Any]:
    return server.http_client().query(sql, server.configuration.token)


def expect_failure(label: str, action: Any, report: common.Report) -> None:
    try:
        action()
    except Exception as error:  # The proxy errors are transport-specific.
        report.check(label, True, type(error).__name__)
        return
    report.check(label, False, "the request unexpectedly succeeded")


def run(binary: Path, workdir: Path | None = None) -> int:
    workdir = common.make_workdir("sonicdb-p8-09-partition", str(workdir) if workdir else None)
    ports = common.free_ports(4)
    configuration = common.ServerConfig(
        data_dir=workdir / "data",
        port=ports[0],
        metrics_port=ports[1],
        http_port=ports[2],
        pgwire_port=ports[3],
    )
    server = common.ServerProcess(common.require_binary(binary), workdir, configuration)
    report = common.Report("P8-09 network partitions")
    proxies: list[common.TcpPartitionProxy] = []
    try:
        server.start()
        query_http(
            server,
            "create collection partition_rows { id: u64 primary, body: text }",
        )
        query_http(
            server,
            "partition_rows | insert [{ id: 1, body: \"a\" }, "
            "{ id: 2, body: \"b\" }, { id: 3, body: \"c\" }]",
        )

        # SonicWire: reset an authenticated client in flight, then reconnect.
        sonic_proxy = common.TcpPartitionProxy("127.0.0.1", configuration.port)
        proxies.append(sonic_proxy)
        sonic_proxy.start()
        sonic = server.sonicwire(port=sonic_proxy.port)
        report.check("SonicWire passes through", sonic.count("partition_rows") == 3)
        sonic_proxy.set_mode(common.PartitionMode.RESET)
        expect_failure("SonicWire reset fails the request", sonic.count, report)
        sonic.close()
        sonic_proxy.set_mode(common.PartitionMode.PASS)
        sonic = server.sonicwire(port=sonic_proxy.port)
        report.check("SonicWire reconnects after reset", sonic.count("partition_rows") == 3)
        sonic.close()

        # pgwire: a reset in the simple-query path must not take the server down.
        pg_proxy = common.TcpPartitionProxy("127.0.0.1", configuration.pgwire_port)
        proxies.append(pg_proxy)
        pg_proxy.start()
        pg = server.pgwire_client(port=pg_proxy.port)
        report.check("pgwire passes through", pg.count("partition_rows") == 3)
        pg_proxy.set_mode(common.PartitionMode.RESET)
        expect_failure("pgwire reset fails the query", lambda: pg.count("partition_rows"), report)
        pg.close()
        pg_proxy.set_mode(common.PartitionMode.PASS)
        pg = server.pgwire_client(port=pg_proxy.port)
        report.check("pgwire reconnects after reset", pg.count("partition_rows") == 3)
        pg.close()

        # HTTP: black-hole an in-flight request, then reconnect.
        http_proxy = common.TcpPartitionProxy("127.0.0.1", configuration.http_port)
        proxies.append(http_proxy)
        http_proxy.start()
        http = common.HttpClient("127.0.0.1", http_proxy.port, timeout=1.0)
        result = http.query("partition_rows | count", configuration.token)
        report.check(
            "HTTP passes through",
            common.row_integer(result.get("rows", [[None]])[0][0]) == 3,
        )
        http_proxy.set_mode(common.PartitionMode.BLACKHOLE)
        expect_failure(
            "HTTP black-hole times out",
            lambda: http.query("partition_rows | count", configuration.token),
            report,
        )
        http.close()
        http_proxy.set_mode(common.PartitionMode.PASS)
        http = common.HttpClient("127.0.0.1", http_proxy.port, timeout=2.0)
        report.check(
            "HTTP reconnects after black-hole",
            http.query("partition_rows | count", configuration.token) is not None,
        )
        http.close()

        report.check("server survives every partition", server.healthz() == 200)
        final_sonic = server.sonicwire(port=sonic_proxy.port)
        report.check(
            "committed rows survive every partition",
            final_sonic.count("partition_rows") == 3,
        )
        final_sonic.close()
        common.report_summary(report)
        return 0 if report.failures == 0 else 1
    finally:
        for proxy in proxies:
            proxy.close()
        if server.alive():
            server.stop("term")
        common.cleanup_paths([workdir])


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--binary",
        type=Path,
        default=common.default_binary(),
        help="path to the debug sonic-server binary",
    )
    parser.add_argument("--workdir", type=Path, default=None)
    arguments = parser.parse_args()
    return run(arguments.binary, arguments.workdir)


if __name__ == "__main__":
    raise SystemExit(main())
