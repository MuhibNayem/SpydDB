#!/usr/bin/env python3
"""Shared building blocks for the P8-09 soak and network-partition harnesses.

This module owns only primitives; the two drivers are ``p8_09_soak.py`` and
``p8_09_partition.py``. Everything here talks to a real ``sonic-server`` child
process over real loopback sockets. Nothing imports the Rust crates, nothing
requires root, and nothing touches a host firewall: partitions are produced by a
loopback TCP proxy that can refuse, reset, or black-hole the byte stream.

The module deliberately has no third-party dependencies. CRC32C is the
SonicWire frame checksum, so a pure-Python table-driven implementation is
included with an optional fast path when a ``crc32c`` package is installed.
"""

from __future__ import annotations

import errno
import http.client
import json
import math
import os
import random
import select
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Iterable, Sequence

# ---------------------------------------------------------------------------
# SonicWire framing constants (mirrors crates/sonic-server/src/protocol.rs).
# ---------------------------------------------------------------------------

MAGIC = b"SNC1"
HEADER_BYTES = 12
DEFAULT_MAX_FRAME_BYTES = 8 * 1024 * 1024

SONICWIRE = "sonicwire"
PGWIRE = "pgwire"
HTTP = "http"

TRANSPORTS = (SONICWIRE, PGWIRE, HTTP)


# ---------------------------------------------------------------------------
# CRC32C
# ---------------------------------------------------------------------------


def _crc32c_table() -> list[int]:
    table = []
    for index in range(256):
        crc = index
        for _ in range(8):
            crc = (crc >> 1) ^ 0x82F63B78 if crc & 1 else crc >> 1
        table.append(crc)
    return table


_CRC32C_TABLE = _crc32c_table()


def _crc32c_python(data: bytes) -> int:
    crc = 0xFFFFFFFF
    table = _CRC32C_TABLE
    for byte in data:
        crc = (crc >> 8) ^ table[(crc ^ byte) & 0xFF]
    return crc ^ 0xFFFFFFFF


def _load_crc32c() -> Callable[[bytes], int]:
    try:  # pragma: no cover - optional accelerator
        import crc32c  # type: ignore

        return lambda data: crc32c.crc32c(data) & 0xFFFFFFFF
    except Exception:
        pass
    try:  # pragma: no cover - optional accelerator
        import google_crc32c  # type: ignore

        return lambda data: int(google_crc32c.value(data)) & 0xFFFFFFFF
    except Exception:
        pass
    return _crc32c_python


crc32c = _load_crc32c()


# ---------------------------------------------------------------------------
# Small utilities
# ---------------------------------------------------------------------------


def parse_duration(text: str) -> float:
    """Parse ``90``, ``30s``, ``5m``, ``2h``, or ``1d`` into seconds."""
    text = str(text).strip()
    if not text:
        raise ValueError("an empty duration is not valid")
    units = {"s": 1.0, "m": 60.0, "h": 3600.0, "d": 86400.0}
    suffix = text[-1].lower()
    if suffix in units:
        value = float(text[:-1])
        return value * units[suffix]
    return float(text)


def format_duration(seconds: float) -> str:
    seconds = max(0.0, float(seconds))
    if seconds >= 86400:
        return f"{seconds / 86400:.2f}d"
    if seconds >= 3600:
        return f"{seconds / 3600:.2f}h"
    if seconds >= 60:
        return f"{seconds / 60:.2f}m"
    return f"{seconds:.1f}s"


def free_ports(count: int) -> list[int]:
    """Reserve ``count`` loopback ports by binding and immediately closing."""
    sockets: list[socket.socket] = []
    ports: list[int] = []
    try:
        for _ in range(count):
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.bind(("127.0.0.1", 0))
            sockets.append(sock)
            ports.append(sock.getsockname()[1])
    finally:
        for sock in sockets:
            sock.close()
    return ports


def now_ms() -> int:
    return time.monotonic_ns() // 1_000_000


def atomic_write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n")
    os.replace(temporary, path)


def append_jsonl(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(payload, sort_keys=True) + "\n")
        handle.flush()
        os.fsync(handle.fileno())


def directory_bytes(path: Path) -> int:
    total = 0
    for root, _directories, files in os.walk(path, onerror=lambda _error: None):
        for name in files:
            try:
                total += os.path.getsize(os.path.join(root, name))
            except OSError:
                continue
    return total


def reset_close(sock: socket.socket) -> None:
    """Close a socket with a TCP RST instead of an orderly FIN."""
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    except OSError:
        pass
    try:
        sock.close()
    except OSError:
        pass


def tcp_probe(host: str, port: int, timeout: float = 1.0) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def scalar(value: Any) -> Any:
    """Unwrap one externally-tagged ``Value`` such as ``{"U64": 7}``."""
    if isinstance(value, dict) and len(value) == 1:
        key, inner = next(iter(value.items()))
        if key in {
            "Null",
            "Bool",
            "U8",
            "U16",
            "U32",
            "U64",
            "I8",
            "I16",
            "I32",
            "I64",
            "F32",
            "F64",
            "String",
            "Text",
            "Bytes",
            "Decimal",
            "Timestamp",
            "Date",
            "Time",
            "Duration",
            "Uuid",
        }:
            return inner
    return value


def row_integer(value: Any) -> int:
    unwrapped = scalar(value)
    if isinstance(unwrapped, bool) or not isinstance(unwrapped, (int, float)):
        raise ValueError(f"expected an integer value, got {value!r}")
    return int(unwrapped)


class HarnessError(RuntimeError):
    """A harness invariant failed."""


# ---------------------------------------------------------------------------
# HTTP helpers (raw sockets so proxy resets surface as exceptions)
# ---------------------------------------------------------------------------


class HttpClient:
    """A minimal HTTP/1.1 client bound to one host and port."""

    def __init__(self, host: str, port: int, timeout: float = 10.0):
        self.host = host
        self.port = port
        self.timeout = timeout
        self.connection: http.client.HTTPConnection | None = None

    def connect(self) -> "HttpClient":
        self.connection = http.client.HTTPConnection(
            self.host, self.port, timeout=self.timeout
        )
        return self

    def close(self) -> None:
        if self.connection is not None:
            try:
                self.connection.close()
            finally:
                self.connection = None

    def request(
        self,
        method: str,
        path: str,
        body: bytes | None = None,
        headers: dict[str, str] | None = None,
    ) -> tuple[int, bytes]:
        if self.connection is None:
            self.connect()
        assert self.connection is not None
        self.connection.request(method, path, body=body, headers=headers or {})
        response = self.connection.getresponse()
        payload = response.read()
        return response.status, payload

    def query(self, sql: str, token: str) -> dict[str, Any]:
        status, payload = self.request(
            "POST",
            "/v1/query",
            body=json.dumps({"sql": sql}).encode(),
            headers={
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json",
            },
        )
        if status != 200:
            raise HarnessError(
                f"the HTTP query failed with {status}: {payload[:400]!r}"
            )
        return json.loads(payload)


def http_get(host: str, port: int, path: str, timeout: float = 2.0) -> tuple[int, str]:
    """A raw GET that never honours proxy environment variables."""
    with socket.create_connection((host, port), timeout=timeout) as sock:
        sock.settimeout(timeout)
        request = (
            f"GET {path} HTTP/1.1\r\nHost: {host}:{port}\r\n"
            "Connection: close\r\n\r\n"
        )
        sock.sendall(request.encode())
        chunks = []
        while True:
            chunk = sock.recv(65536)
            if not chunk:
                break
            chunks.append(chunk)
    raw = b"".join(chunks)
    head, _, body = raw.partition(b"\r\n\r\n")
    status_line = head.split(b"\r\n", 1)[0].decode("latin-1", "replace")
    try:
        status = int(status_line.split(" ")[1])
    except (IndexError, ValueError):
        status = 0
    return status, body.decode("utf-8", "replace")


def parse_prometheus(text: str) -> dict[str, float]:
    metrics: dict[str, float] = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split()
        if len(parts) < 2:
            continue
        try:
            metrics[parts[0]] = float(parts[1])
        except ValueError:
            continue
    return metrics


# ---------------------------------------------------------------------------
# SonicWire client
# ---------------------------------------------------------------------------


class SonicWireError(HarnessError):
    """The SonicWire exchange failed."""


class SonicWireClosed(SonicWireError):
    """The peer closed the connection (or the proxy reset it)."""


class QueryError(SonicWireError):
    """The server answered with an error response."""

    def __init__(self, message: str, query_id: int | None = None):
        super().__init__(message)
        self.message = message
        self.query_id = query_id


class SonicWireClient:
    """One authenticated SonicWire connection."""

    #: Linux ``TCP_QUICKACK`` disables the delayed ACK timer on the client
    #: side. The SonicWire listener does not set ``TCP_NODELAY`` on accepted
    #: sockets (unlike the HTTP and PostgreSQL listeners), so a small request
    #: whose response is written as a 12-byte header plus a body waits for the
    #: delayed ACK and adds roughly 40 ms per exchange. The harness asks for
    #: quick ACKs so that it measures the server rather than the ACK timer; this
    #: is best effort and silently disabled where the option does not exist.
    TCP_QUICKACK = getattr(socket, "TCP_QUICKACK", None)

    def __init__(
        self,
        host: str,
        port: int,
        timeout: float = 10.0,
        connect_timeout: float = 5.0,
        quickack: bool = True,
    ):
        self.host = host
        self.port = port
        self.timeout = timeout
        self.connect_timeout = connect_timeout
        self.sock: socket.socket | None = None
        self._next_id = 1
        self._quickack = quickack and self.TCP_QUICKACK is not None
        self.connect()

    # -- connection management ------------------------------------------------

    def connect(self) -> None:
        sock = socket.create_connection(
            (self.host, self.port), timeout=self.connect_timeout
        )
        sock.settimeout(self.timeout)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.sock = sock

    def close(self) -> None:
        """Close the socket, waking any thread blocked in ``recv`` on it."""
        if self.sock is not None:
            try:
                self.sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                self.sock.close()
            except OSError:
                pass
            finally:
                self.sock = None

    def reconnect(self, timeout: float | None = None) -> None:
        self.close()
        if timeout is not None:
            self.timeout = timeout
        self.connect()

    @property
    def connected(self) -> bool:
        return self.sock is not None

    # -- framing --------------------------------------------------------------

    def _ask_quickack(self) -> None:
        if not self._quickack:
            return
        assert self.sock is not None
        try:
            self.sock.setsockopt(socket.IPPROTO_TCP, self.TCP_QUICKACK, 1)
        except OSError:
            self._quickack = False

    def _read_exact(self, length: int) -> bytes:
        assert self.sock is not None
        chunks = bytearray()
        while len(chunks) < length:
            self._ask_quickack()
            chunk = self.sock.recv(length - len(chunks))
            if not chunk:
                raise SonicWireClosed("the server closed the connection")
            chunks.extend(chunk)
        return bytes(chunks)

    def send_frame(self, body: bytes) -> None:
        assert self.sock is not None
        header = bytearray()
        header.extend(MAGIC)
        header.extend(struct.pack(">I", len(body)))
        header.extend(struct.pack(">I", crc32c(body)))
        self.sock.sendall(bytes(header) + body)

    def read_frame(self) -> bytes:
        header = self._read_exact(HEADER_BYTES)
        if header[:4] != MAGIC:
            raise SonicWireError(f"the frame begins with {header[:4]!r}, not SNC1")
        length = struct.unpack(">I", header[4:8])[0]
        if length > DEFAULT_MAX_FRAME_BYTES:
            raise SonicWireError(f"the frame length {length} is out of bounds")
        expected = struct.unpack(">I", header[8:12])[0]
        body = self._read_exact(length)
        actual = crc32c(body)
        if actual != expected:
            raise SonicWireError(
                f"the frame checksum is {actual:08x}, not {expected:08x}"
            )
        return body

    def exchange(self, request: dict[str, Any]) -> dict[str, Any]:
        self.send_frame(json.dumps(request, separators=(",", ":")).encode())
        return json.loads(self.read_frame())

    # -- operations -----------------------------------------------------------

    def authenticate(self, token: str) -> str:
        response = self.exchange({"type": "authenticate", "token": token})
        if response.get("type") != "authenticated":
            raise SonicWireError(f"authentication failed: {response}")
        return str(response.get("user", ""))

    def ping(self) -> None:
        response = self.exchange({"type": "ping"})
        if response.get("type") != "pong":
            raise SonicWireError(f"the ping returned {response}")

    def query(self, sql: str, query_id: int | None = None) -> dict[str, Any]:
        if query_id is None:
            query_id = self._next_id
            self._next_id += 1
        response = self.exchange(
            {"type": "query", "id": query_id, "sql": sql, "parameters": []}
        )
        kind = response.get("type")
        if kind == "error":
            raise QueryError(str(response.get("message", "")), query_id)
        if kind != "result":
            raise SonicWireError(f"the query returned {response}")
        return response

    def rows(self, sql: str) -> list[list[Any]]:
        return list(self.query(sql).get("rows", []))

    def one(self, sql: str) -> Any:
        rows = self.rows(sql)
        if not rows or not rows[0]:
            raise SonicWireError(f"the query returned no row: {sql}")
        return rows[0][0]

    def count(self, collection: str) -> int:
        return row_integer(self.one(f"{collection} | count"))

    def count_where(self, collection: str, predicate: str) -> int:
        return row_integer(self.one(f"{collection} | where {predicate} | count"))


# ---------------------------------------------------------------------------
# PostgreSQL wire client (simple query protocol only)
# ---------------------------------------------------------------------------


class PgwireError(HarnessError):
    """The PostgreSQL-wire exchange failed."""


class PgwireClosed(PgwireError):
    """The peer closed the connection (or the proxy reset it)."""


class PgwireQueryError(PgwireError):
    """The server answered with an ErrorResponse."""


class PgwireClient:
    """A minimal PostgreSQL v3 simple-query client.

    The server accepts a configured token as the clear-text password for the
    user of the same name (see ``startup_authenticated`` in
    ``crates/sonic-server/src/pgwire.rs``), which is what this client sends.
    """

    def __init__(
        self,
        host: str,
        port: int,
        user: str,
        password: str,
        database: str = "sonicdb",
        timeout: float = 10.0,
        connect_timeout: float = 5.0,
    ):
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.database = database
        self.timeout = timeout
        self.connect_timeout = connect_timeout
        self.sock: socket.socket | None = None
        self.parameters: dict[str, str] = {}
        self.connect()

    def connect(self) -> None:
        sock = socket.create_connection(
            (self.host, self.port), timeout=self.connect_timeout
        )
        sock.settimeout(self.timeout)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.sock = sock
        try:
            self._startup()
        except Exception:
            self.close()
            raise

    def close(self) -> None:
        if self.sock is not None:
            try:
                self.sock.sendall(b"X" + struct.pack(">I", 4))
            except OSError:
                pass
            try:
                self.sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                self.sock.close()
            except OSError:
                pass
            finally:
                self.sock = None

    def reconnect(self, timeout: float | None = None) -> None:
        self.close()
        if timeout is not None:
            self.timeout = timeout
        self.connect()

    def _send(self, kind: bytes, payload: bytes) -> None:
        assert self.sock is not None
        self.sock.sendall(kind + struct.pack(">I", len(payload) + 4) + payload)

    def _read_exact(self, length: int) -> bytes:
        assert self.sock is not None
        chunks = bytearray()
        while len(chunks) < length:
            chunk = self.sock.recv(length - len(chunks))
            if not chunk:
                raise PgwireClosed("the server closed the connection")
            chunks.extend(chunk)
        return bytes(chunks)

    def _message(self) -> tuple[bytes, bytes]:
        header = self._read_exact(5)
        kind = header[:1]
        length = struct.unpack(">I", header[1:])[0]
        if length < 4:
            raise PgwireError(f"the message length {length} is invalid")
        return kind, self._read_exact(length - 4)

    @staticmethod
    def _error_fields(body: bytes) -> dict[str, str]:
        fields: dict[str, str] = {}
        index = 0
        while index < len(body):
            code = body[index : index + 1]
            index += 1
            if code == b"\x00" or not code:
                break
            end = body.find(b"\x00", index)
            if end < 0:
                break
            fields[code.decode("latin-1")] = body[index:end].decode("utf-8", "replace")
            index = end + 1
        return fields

    def _startup(self) -> None:
        payload = struct.pack(">I", 196608)
        for key, value in (
            ("user", self.user),
            ("database", self.database),
            ("application_name", "p8-09-partition"),
        ):
            payload += key.encode() + b"\x00" + value.encode() + b"\x00"
        payload += b"\x00"
        assert self.sock is not None
        self.sock.sendall(struct.pack(">I", len(payload) + 4) + payload)
        while True:
            kind, body = self._message()
            if kind == b"R":
                code = struct.unpack(">I", body[:4])[0]
                if code == 3:  # cleartext password
                    self._send(b"p", self.password.encode() + b"\x00")
                    continue
                if code == 0:
                    continue
                raise PgwireError(f"unsupported authentication request {code}")
            if kind == b"E":
                fields = self._error_fields(body)
                raise PgwireError(fields.get("M", "authentication failed"))
            if kind == b"S":
                name, _, value = body.partition(b"\x00")
                self.parameters[name.decode("latin-1")] = value.rstrip(b"\x00").decode(
                    "utf-8", "replace"
                )
                continue
            if kind == b"K":
                continue
            if kind == b"Z":
                return
            if kind == b"N":
                continue
            raise PgwireError(f"unexpected startup message {kind!r}")

    def simple(self, sql: str) -> list[list[str | None]]:
        """Run one simple-query statement and return its DataRow values."""
        self._send(b"Q", sql.encode() + b"\x00")
        rows: list[list[str | None]] = []
        error: str | None = None
        while True:
            kind, body = self._message()
            if kind == b"D":
                count = struct.unpack(">H", body[:2])[0]
                index = 2
                row: list[str | None] = []
                for _ in range(count):
                    length = struct.unpack(">i", body[index : index + 4])[0]
                    index += 4
                    if length < 0:
                        row.append(None)
                    else:
                        row.append(body[index : index + length].decode("utf-8", "replace"))
                        index += length
                rows.append(row)
            elif kind == b"E":
                fields = self._error_fields(body)
                error = fields.get("M", "the statement failed")
            elif kind == b"Z":
                break
            elif kind in (b"T", b"C", b"I", b"N", b"S"):
                continue
            else:
                raise PgwireError(f"unexpected query message {kind!r}")
        if error is not None:
            raise PgwireQueryError(error)
        return rows

    def count(self, table: str) -> int:
        rows = self.simple(f"SELECT count(*) FROM {table}")
        if not rows or not rows[0]:
            raise PgwireError(f"the count returned no row: {rows}")
        return int(rows[0][0])


# ---------------------------------------------------------------------------
# Fault-injecting loopback TCP proxy
# ---------------------------------------------------------------------------


class PartitionMode:
    PASS = "pass"
    REFUSE = "refuse"
    RESET = "reset"
    BLACKHOLE = "blackhole"


_MODES = (
    PartitionMode.PASS,
    PartitionMode.REFUSE,
    PartitionMode.RESET,
    PartitionMode.BLACKHOLE,
)


@dataclass
class ProxyCounters:
    accepted: int = 0
    refused: int = 0
    active: int = 0
    completed: int = 0
    reset_by_fault: int = 0
    bytes_client_to_server: int = 0
    bytes_server_to_client: int = 0

    def as_dict(self) -> dict[str, int]:
        return {
            "accepted": self.accepted,
            "refused": self.refused,
            "active": self.active,
            "completed": self.completed,
            "reset_by_fault": self.reset_by_fault,
            "bytes_client_to_server": self.bytes_client_to_server,
            "bytes_server_to_client": self.bytes_server_to_client,
        }


class _Relay:
    def __init__(self, proxy: "TcpPartitionProxy", client: socket.socket):
        self.proxy = proxy
        self.client = client
        self.upstream: socket.socket | None = None
        self.closed = False
        self.admitted = False
        self.faulted = False
        self.finished = False
        self.thread = threading.Thread(
            target=self.run, name=f"{proxy.name}-relay", daemon=True
        )

    def start(self) -> None:
        self.thread.start()

    def stop(self) -> None:
        self.closed = True
        try:
            self.client.close()
        except OSError:
            pass
        if self.upstream is not None:
            try:
                self.upstream.close()
            except OSError:
                pass

    def reset(self) -> None:
        self.faulted = True
        self.closed = True
        reset_close(self.client)
        if self.upstream is not None:
            reset_close(self.upstream)

    # -- main relay ---------------------------------------------------------

    def run(self) -> None:
        proxy = self.proxy
        try:
            if proxy.mode in (PartitionMode.REFUSE, PartitionMode.RESET):
                proxy._note_refused()
                reset_close(self.client)
                return
            if proxy.mode == PartitionMode.BLACKHOLE:
                self._hold_without_upstream()
                return
            try:
                self.upstream = socket.create_connection(
                    (proxy.upstream_host, proxy.upstream_port), timeout=5.0
                )
            except OSError:
                proxy._note_failed_upstream()
                reset_close(self.client)
                return
            self.admitted = True
            proxy._note_accepted()
            self._relay()
        finally:
            proxy._forget(self)
            self._finish()

    def _hold_without_upstream(self) -> None:
        """A black-holed handshake: accept the TCP connection, forward nothing."""
        proxy = self.proxy
        self.admitted = True
        proxy._note_accepted()
        self.client.setblocking(False)
        try:
            while not proxy.stopped and not self.closed:
                mode = proxy.mode
                if mode in (PartitionMode.RESET, PartitionMode.REFUSE):
                    self.faulted = True
                    proxy._note_reset()
                    reset_close(self.client)
                    return
                if mode == PartitionMode.PASS:
                    try:
                        self.upstream = socket.create_connection(
                            (proxy.upstream_host, proxy.upstream_port), timeout=5.0
                        )
                    except OSError:
                        reset_close(self.client)
                        return
                    self.client.setblocking(True)
                    self._relay()
                    return
                try:
                    peeked = self.client.recv(1, socket.MSG_PEEK)
                except BlockingIOError:
                    peeked = b"\x01"
                except OSError:
                    return
                if not peeked:
                    return
                select.select([self.client], [], [], 0.02)
        finally:
            try:
                self.client.setblocking(True)
            except OSError:
                pass

    def _relay(self) -> None:
        proxy = self.proxy
        assert self.upstream is not None
        for sock in (self.client, self.upstream):
            sock.setblocking(False)
        client_read_open = True
        upstream_read_open = True
        while not proxy.stopped and not self.closed:
            mode = proxy.mode
            if mode in (PartitionMode.RESET, PartitionMode.REFUSE):
                self.faulted = True
                proxy._note_reset()
                reset_close(self.client)
                reset_close(self.upstream)
                return
            if mode == PartitionMode.BLACKHOLE:
                # Packets are "dropped": do not move a single byte, but notice
                # a peer that gives up so the relay does not leak.
                if not self._peer_alive(self.client, client_read_open):
                    return
                if not self._peer_alive(self.upstream, upstream_read_open):
                    return
                continue
            sources = []
            if client_read_open:
                sources.append(self.client)
            if upstream_read_open:
                sources.append(self.upstream)
            if not sources:
                return
            try:
                readable, _, errored = select.select(sources, [], sources, 0.05)
            except (OSError, ValueError):
                return
            if errored:
                return
            for source in readable:
                target = self.upstream if source is self.client else self.client
                try:
                    data = source.recv(65536)
                except BlockingIOError:
                    continue
                except OSError:
                    return
                if not data:
                    try:
                        target.shutdown(socket.SHUT_WR)
                    except OSError:
                        pass
                    if source is self.client:
                        client_read_open = False
                    else:
                        upstream_read_open = False
                    continue
                if source is self.client:
                    proxy._count_bytes("c2s", len(data))
                else:
                    proxy._count_bytes("s2c", len(data))
                if not self._send_all(target, data):
                    return

    @staticmethod
    def _send_all(target: socket.socket, data: bytes) -> bool:
        view = memoryview(data)
        while view:
            try:
                sent = target.send(view)
            except BlockingIOError:
                select.select([], [target], [], 0.05)
                continue
            except OSError:
                return False
            if sent == 0:
                return False
            view = view[sent:]
        return True

    @staticmethod
    def _peer_alive(sock: socket.socket, read_open: bool) -> bool:
        if not read_open:
            return False
        try:
            peeked = sock.recv(1, socket.MSG_PEEK)
        except BlockingIOError:
            return True
        except OSError:
            return False
        return bool(peeked)

    def _finish(self) -> None:
        if self.finished:
            return
        self.finished = True
        self.closed = True
        for sock in (self.upstream, self.client):
            if sock is None:
                continue
            try:
                sock.close()
            except OSError:
                pass
        self.proxy._note_finished(self.admitted, self.faulted)


class TcpPartitionProxy:
    """A loopback TCP proxy with four partition modes.

    ``pass``       forward bytes normally.
    ``refuse``     reset every new connection and every active connection.
    ``reset``      reset every active connection and keep resetting new ones.
    ``blackhole``  accept connections but move no bytes at all in either
                   direction, so peers see a silent partition rather than a
                   refusal. Queued bytes flow again after ``pass``.
    """

    def __init__(
        self,
        upstream_host: str,
        upstream_port: int,
        name: str = "proxy",
        listen_host: str = "127.0.0.1",
    ):
        self.upstream_host = upstream_host
        self.upstream_port = upstream_port
        self.name = name
        self.listen_host = listen_host
        self._mode = PartitionMode.PASS
        self._lock = threading.Lock()
        self._relays: set[_Relay] = set()
        self._counters = ProxyCounters()
        self._listener: socket.socket | None = None
        self._thread: threading.Thread | None = None
        self.stopped = False
        self.port = 0

    # -- lifecycle ----------------------------------------------------------

    def start(self) -> int:
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind((self.listen_host, 0))
        listener.listen(128)
        listener.settimeout(0.1)
        self._listener = listener
        self.port = listener.getsockname()[1]
        self._thread = threading.Thread(
            target=self._accept_loop, name=f"{self.name}-accept", daemon=True
        )
        self._thread.start()
        return self.port

    def close(self) -> None:
        self.stopped = True
        with self._lock:
            relays = list(self._relays)
        for relay in relays:
            relay.reset()
        if self._listener is not None:
            try:
                self._listener.close()
            except OSError:
                pass
        if self._thread is not None:
            self._thread.join(timeout=5)
        for relay in relays:
            relay.thread.join(timeout=5)

    # -- control ------------------------------------------------------------

    @property
    def mode(self) -> str:
        return self._mode

    def set_mode(self, mode: str) -> None:
        if mode not in _MODES:
            raise HarnessError(f"unknown partition mode {mode!r}")
        self._mode = mode
        if mode in (PartitionMode.RESET, PartitionMode.REFUSE):
            with self._lock:
                relays = list(self._relays)
            for relay in relays:
                relay.reset()

    def counters(self) -> dict[str, int]:
        with self._lock:
            return self._counters.as_dict()

    # -- internals ----------------------------------------------------------

    def _accept_loop(self) -> None:
        assert self._listener is not None
        while not self.stopped:
            try:
                client, _peer = self._listener.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            client.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            relay = _Relay(self, client)
            with self._lock:
                self._relays.add(relay)
            relay.start()

    def _forget(self, relay: _Relay) -> None:
        with self._lock:
            self._relays.discard(relay)

    def _note_accepted(self) -> None:
        with self._lock:
            self._counters.accepted += 1
            self._counters.active += 1

    def _note_refused(self) -> None:
        with self._lock:
            self._counters.refused += 1

    def _note_failed_upstream(self) -> None:
        with self._lock:
            self._counters.refused += 1

    def _note_reset(self) -> None:
        with self._lock:
            self._counters.reset_by_fault += 1

    def _note_finished(self, admitted: bool, faulted: bool) -> None:
        with self._lock:
            if admitted and self._counters.active > 0:
                self._counters.active -= 1
            if not faulted:
                self._counters.completed += 1

    def _count_bytes(self, direction: str, count: int) -> None:
        with self._lock:
            if direction == "c2s":
                self._counters.bytes_client_to_server += count
            else:
                self._counters.bytes_server_to_client += count


# ---------------------------------------------------------------------------
# sonic-server child process
# ---------------------------------------------------------------------------


@dataclass
class ServerConfig:
    data_dir: Path
    token: str = "p8-09-token"
    user: str = "p8admin"
    role: str = "admin"
    port: int = 0
    metrics_port: int = 0
    http_port: int = 0
    pgwire_port: int = 0
    max_connections: int = 128
    extra: dict[str, Any] = field(default_factory=dict)

    def as_json(self) -> dict[str, Any]:
        document: dict[str, Any] = {
            "data_dir": str(self.data_dir),
            "bind_address": "127.0.0.1",
            "port": self.port,
            "metrics_bind": f"127.0.0.1:{self.metrics_port}",
            "http_bind": f"127.0.0.1:{self.http_port}",
            "pgwire_bind": f"127.0.0.1:{self.pgwire_port}",
            "max_connections": self.max_connections,
            "tokens": [
                {
                    "token": self.token,
                    "user": self.user,
                    "roles": [self.role],
                }
            ],
            "bootstrap_role": self.role,
        }
        document.update(self.extra)
        return document


class ServerProcess:
    """A supervised ``sonic-server`` child with deterministic lifecycle."""

    def __init__(
        self,
        binary: Path,
        workdir: Path,
        configuration: ServerConfig,
        log_name: str = "server.log",
    ):
        self.binary = Path(binary)
        self.workdir = Path(workdir)
        self.configuration = configuration
        self.log_path = self.workdir / log_name
        self.config_path = self.workdir / "server.json"
        self.process: subprocess.Popen[bytes] | None = None
        self.starts = 0
        self._log_handle = None

    # -- configuration ------------------------------------------------------

    def write_config(self) -> Path:
        self.workdir.mkdir(parents=True, exist_ok=True)
        self.config_path.write_text(
            json.dumps(self.configuration.as_json(), indent=2) + "\n"
        )
        return self.config_path

    # -- lifecycle ----------------------------------------------------------

    def start(self, timeout: float = 30.0) -> None:
        if self.process is not None and self.process.poll() is None:
            raise HarnessError("the server is already running")
        self.write_config()
        self._log_handle = self.log_path.open("ab")
        self._log_handle.write(
            f"\n=== start {self.starts + 1} at {time.strftime('%Y-%m-%dT%H:%M:%S')} ===\n".encode()
        )
        self._log_handle.flush()
        self.process = subprocess.Popen(
            [str(self.binary), "--config", str(self.config_path)],
            stdout=self._log_handle,
            stderr=subprocess.STDOUT,
            cwd=str(self.workdir),
            start_new_session=True,
        )
        self.starts += 1
        self.wait_ready(timeout)

    def wait_ready(self, timeout: float = 30.0) -> None:
        assert self.process is not None
        deadline = time.monotonic() + timeout
        last_error = "no probe ran"
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise HarnessError(
                    "the server exited before readiness "
                    f"(status {self.process.returncode}):\n{self.log_tail(40)}"
                )
            try:
                status, body = http_get(
                    "127.0.0.1", self.configuration.metrics_port, "/healthz"
                )
                if status == 200 and body.strip() == "ok":
                    return
                last_error = f"healthz returned {status}: {body.strip()}"
            except OSError as error:
                last_error = str(error)
            time.sleep(0.05)
        raise HarnessError(
            f"the server did not become ready in {timeout:.1f}s ({last_error}):\n"
            f"{self.log_tail(40)}"
        )

    def alive(self) -> bool:
        return self.process is not None and self.process.poll() is None

    def pid(self) -> int | None:
        return self.process.pid if self.process is not None else None

    def stop(self, mode: str = "term", timeout: float = 45.0) -> int:
        """Stop the server; ``mode`` is ``term``, ``int``, or ``kill``."""
        process = self.process
        if process is None:
            return 0
        if process.poll() is not None:
            self._close_log()
            self.process = None
            return process.returncode
        signal_number = {
            "term": signal.SIGTERM,
            "int": signal.SIGINT,
            "kill": signal.SIGKILL,
        }[mode]
        try:
            os.kill(process.pid, signal_number)
        except ProcessLookupError:
            pass
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if process.poll() is not None:
                break
            time.sleep(0.02)
        if process.poll() is None:
            process.kill()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                pass
            raise HarnessError(
                f"the server ignored SIG{signal_number} and was killed; log tail:\n"
                f"{self.log_tail(40)}"
            )
        self._close_log()
        self.process = None
        return process.returncode

    def _close_log(self) -> None:
        if self._log_handle is not None:
            try:
                self._log_handle.close()
            except OSError:
                pass
            self._log_handle = None

    def kill(self) -> None:
        process = self.process
        if process is None:
            return
        if process.poll() is None:
            try:
                process.kill()
            except ProcessLookupError:
                pass
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                pass
        self._close_log()
        self.process = None

    # -- observation --------------------------------------------------------

    def healthz(self) -> int:
        try:
            status, _ = http_get("127.0.0.1", self.configuration.metrics_port, "/healthz")
            return status
        except OSError:
            return 0

    def readyz(self) -> int:
        try:
            status, _ = http_get("127.0.0.1", self.configuration.metrics_port, "/readyz")
            return status
        except OSError:
            return 0

    def metrics(self) -> dict[str, float]:
        try:
            status, body = http_get(
                "127.0.0.1", self.configuration.metrics_port, "/metrics"
            )
        except OSError:
            return {}
        if status != 200:
            return {}
        return parse_prometheus(body)

    def data_dir_bytes(self) -> int:
        return directory_bytes(Path(self.configuration.data_dir))

    def log_tail(self, lines: int = 40) -> str:
        try:
            content = self.log_path.read_text(errors="replace").splitlines()
        except OSError:
            return "<no server log>"
        return "\n".join(content[-lines:])

    def log_has_panic(self) -> bool:
        try:
            content = self.log_path.read_text(errors="replace")
        except OSError:
            return False
        return "panicked at" in content or "RUST_BACKTRACE" in content

    # -- convenience clients ------------------------------------------------

    def sonicwire(
        self, timeout: float = 10.0, host: str = "127.0.0.1", port: int | None = None
    ) -> SonicWireClient:
        client = SonicWireClient(
            host, port or self.configuration.port, timeout=timeout
        )
        client.authenticate(self.configuration.token)
        return client

    def http_client(self, timeout: float = 10.0, port: int | None = None) -> HttpClient:
        return HttpClient("127.0.0.1", port or self.configuration.http_port, timeout)

    def pgwire_client(
        self,
        timeout: float = 10.0,
        host: str = "127.0.0.1",
        port: int | None = None,
    ) -> PgwireClient:
        return PgwireClient(
            host,
            port or self.configuration.pgwire_port,
            self.configuration.user,
            self.configuration.token,
            timeout=timeout,
        )


# ---------------------------------------------------------------------------
# Binary and workspace discovery
# ---------------------------------------------------------------------------


def workspace_root() -> Path:
    return Path(__file__).resolve().parent.parent


def default_binary(name: str = "sonic-server") -> Path:
    return workspace_root() / "target" / "debug" / name


def require_binary(path: Path) -> Path:
    path = Path(path)
    if not path.is_file() or not os.access(path, os.X_OK):
        raise HarnessError(
            f"the binary {path} is missing; build it first "
            f"(cargo build -p sonic-server --bin sonic-server)"
        )
    return path


def default_tmp_root() -> Path:
    """Honour the caller's TMPDIR, then fall back to the workspace target."""
    configured = os.environ.get("TMPDIR")
    root = Path(configured) if configured else workspace_root() / "target" / "tmp"
    root.mkdir(parents=True, exist_ok=True)
    return root


def make_workdir(prefix: str, supplied: str | None = None) -> Path:
    if supplied:
        path = Path(supplied).resolve()
        path.mkdir(parents=True, exist_ok=True)
        return path
    return Path(tempfile.mkdtemp(prefix=prefix, dir=str(default_tmp_root())))


def _ancestors(pid: int) -> set[int]:
    """Return ``pid`` and every ancestor recorded in /proc."""
    seen: set[int] = set()
    current = pid
    for _ in range(64):
        if current <= 1 or current in seen:
            break
        seen.add(current)
        try:
            stat = Path(f"/proc/{current}/stat").read_text()
        except OSError:
            break
        # The command name is parenthesised and may contain spaces, so parse
        # the fields after the final ')'.
        try:
            fields = stat.rsplit(")", 1)[1].split()
            current = int(fields[1])
        except (IndexError, ValueError):
            break
    return seen


def sibling_processes(pattern: str) -> list[int]:
    """PIDs that mention ``pattern`` and are not this process or its ancestors.

    Ancestors are excluded because the shell wrapper that launches a harness
    carries the work directory in its own command line.
    """
    matches: list[int] = []
    proc = Path("/proc")
    if not proc.is_dir():
        return matches
    excluded = _ancestors(os.getpid())
    for entry in proc.iterdir():
        if not entry.name.isdigit():
            continue
        pid = int(entry.name)
        if pid in excluded:
            continue
        try:
            command = (entry / "cmdline").read_bytes().replace(b"\x00", b" ").decode(
                "utf-8", "replace"
            )
        except OSError:
            continue
        if pattern in command:
            matches.append(pid)
    return matches


def percentile(samples: Sequence[float], fraction: float) -> float:
    if not samples:
        return 0.0
    ordered = sorted(samples)
    index = min(len(ordered) - 1, max(0, int(math.ceil(fraction * len(ordered))) - 1))
    return ordered[index]


@dataclass
class LatencyReservoir:
    """A bounded reservoir of latency samples with exact sum and count."""

    limit: int = 4096
    count: int = 0
    total: float = 0.0
    maximum: float = 0.0
    samples: list[float] = field(default_factory=list)

    def record(self, value: float) -> None:
        self.count += 1
        self.total += value
        if value > self.maximum:
            self.maximum = value
        if len(self.samples) < self.limit:
            self.samples.append(value)
        else:
            replacement = random.randint(0, self.count - 1)
            if replacement < self.limit:
                self.samples[replacement] = value

    def summary(self) -> dict[str, float]:
        return {
            "count": float(self.count),
            "mean_ms": (self.total / self.count) if self.count else 0.0,
            "p50_ms": percentile(self.samples, 0.50),
            "p95_ms": percentile(self.samples, 0.95),
            "p99_ms": percentile(self.samples, 0.99),
            "max_ms": self.maximum,
        }


class SignalFlag:
    """Turn SIGINT/SIGTERM into a flag the harness can poll."""

    def __init__(self, names: Iterable[int] = (signal.SIGINT, signal.SIGTERM)):
        self.event = threading.Event()
        self.received: int | None = None
        self._names = tuple(names)
        self._previous: dict[int, Any] = {}

    def install(self) -> None:
        for name in self._names:
            self._previous[name] = signal.getsignal(name)
            signal.signal(name, self._handle)

    def restore(self) -> None:
        for name, handler in self._previous.items():
            signal.signal(name, handler)
        self._previous.clear()

    def _handle(self, number: int, _frame: Any) -> None:
        self.received = number
        self.event.set()

    @property
    def requested(self) -> bool:
        return self.event.is_set()

    def exit_code(self) -> int:
        if self.received is None:
            return 0
        return 128 + int(self.received)


@dataclass
class Report:
    """A tiny pass/fail accumulator for operator-readable output."""

    name: str
    checks: list[dict[str, Any]] = field(default_factory=list)
    started_at: float = field(default_factory=time.time)

    def check(self, label: str, passed: bool, detail: str = "") -> bool:
        self.checks.append(
            {
                "check": label,
                "result": "pass" if passed else "FAIL",
                "detail": detail,
            }
        )
        prefix = "ok  " if passed else "FAIL"
        print(f"  {prefix} {label}" + (f"  [{detail}]" if detail else ""), flush=True)
        return passed

    @property
    def failures(self) -> int:
        return sum(1 for check in self.checks if check["result"] != "pass")

    def as_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "started_at": self.started_at,
            "elapsed_seconds": round(time.time() - self.started_at, 3),
            "checks": self.checks,
            "failures": self.failures,
        }


def report_summary(report: Report) -> None:
    total = len(report.checks)
    print(
        f"{report.name}: {total - report.failures}/{total} checks passed",
        flush=True,
    )


def cleanup_paths(paths: Iterable[Path]) -> None:
    for path in paths:
        try:
            shutil.rmtree(path, ignore_errors=True)
        except OSError:
            continue


def ensure_absent(path: Path) -> None:
    if path.exists():
        shutil.rmtree(path)


def die(message: str, code: int = 2) -> None:
    print(f"error: {message}", file=sys.stderr, flush=True)
    raise SystemExit(code)
