"""SpydWire framing.

A frame is a 12-byte header followed by a JSON body::

    +--------+--------+--------+--------+--------+--------+
    | "SPD1"          | body length (u32 BE) | CRC32C (u32 BE) |
    +--------+--------+--------+--------+--------+--------+

The checksum covers the body only.  The reader refuses an oversized frame from
the header alone and never resynchronises after a partial frame: a damaged
stream kills the connection.
"""

from __future__ import annotations

import json
import socket
import struct
from typing import Any

from .errors import SpydProtocolError, SpydTimeoutError

MAGIC = b"SPD1"
MAGIC_V2 = b"SPD2"
HEADER_BYTES = 12
DEFAULT_MAX_FRAME_BYTES = 8 * 1024 * 1024

_POLY = 0x82F63B78
_CRC_TABLE: tuple[int, ...]


def _build_table() -> tuple[int, ...]:
    table = []
    for index in range(256):
        value = index
        for _ in range(8):
            value = (value >> 1) ^ _POLY if value & 1 else value >> 1
        table.append(value)
    return tuple(table)


_CRC_TABLE = _build_table()


def crc32c(data: bytes | bytearray | memoryview) -> int:
    """CRC-32C (Castagnoli) with the standard init/xorout of 0xFFFFFFFF."""
    crc = 0xFFFFFFFF
    table = _CRC_TABLE
    for byte in data:
        crc = (crc >> 8) ^ table[(crc ^ byte) & 0xFF]
    return crc ^ 0xFFFFFFFF


def encode_frame(body: bytes) -> bytes:
    """Return one complete SPD1 frame for ``body``."""
    if len(body) > 0xFFFFFFFF:
        raise SpydProtocolError("a frame body is larger than a u32")
    header = MAGIC + struct.pack(">II", len(body), crc32c(body))
    return header + body


def decode_frame_versioned(
    header: bytes | bytearray | memoryview,
    body: bytes | bytearray | memoryview,
    maximum: int,
) -> tuple[bool, bytes | bytearray | memoryview]:
    """Validate an ``SPD1`` or ``SPD2`` header/body pair and return ``(is_binary, body)``."""
    if len(header) != HEADER_BYTES:
        raise SpydProtocolError("a SpydWire header is 12 bytes")
    magic = bytes(header[:4])
    if magic == MAGIC_V2:
        is_binary = True
    elif magic == MAGIC:
        is_binary = False
    else:
        raise SpydProtocolError(
            "the frame does not begin with the SpydWire magic: " + magic.hex()
        )
    length, expected = struct.unpack(">II", header[4:])
    if length > maximum:
        raise SpydProtocolError(
            f"a frame of {length} bytes exceeds the {maximum}-byte bound"
        )
    if len(body) != length:
        raise SpydProtocolError("the frame body is shorter than its header says")
    actual = crc32c(body)
    if actual != expected:
        raise SpydProtocolError(
            f"the frame checksum does not match: expected {expected:08x}, got {actual:08x}"
        )
    return is_binary, body


def decode_frame(header: bytes, body: bytes, maximum: int) -> bytes:
    """Validate an SPD1 header/body pair and return the body."""
    is_binary, checked = decode_frame_versioned(header, body, maximum)
    if is_binary:
        raise SpydProtocolError("expected SPD1 JSON frame, got SPD2 binary frame")
    return bytes(checked)


def dumps(message: dict[str, Any]) -> bytes:
    """Encode one wire message.

    ``allow_nan=False`` matters: JSON has no NaN, and the Rust peer would decode
    a bare ``null`` instead of a float, silently changing the value.
    """
    return json.dumps(
        message,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def loads(body: bytes) -> dict[str, Any]:
    """Decode one wire message."""
    try:
        value = json.loads(body)
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise SpydProtocolError(f"the response is not valid JSON: {error}") from error
    if not isinstance(value, dict) or not isinstance(value.get("type"), str):
        raise SpydProtocolError("the response has no `type`")
    return value


def recv_exact(sock: socket.socket, count: int) -> bytes:
    """Read exactly ``count`` bytes or fail.

    A timeout or EOF leaves the stream in an unknown position, so callers must
    discard the connection rather than retry.
    """
    chunks = []
    remaining = count
    while remaining:
        try:
            chunk = sock.recv(remaining)
        except TimeoutError as error:
            raise SpydTimeoutError(
                "the server did not answer within the socket timeout"
            ) from error
        except OSError as error:
            raise SpydProtocolError(f"the connection failed while reading: {error}") from error
        if not chunk:
            raise SpydProtocolError("the connection closed in the middle of a frame")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


class FrameReaderBuffer:
    """64 KiB buffered reader reading complete ``SPD1`` or ``SPD2`` frames."""

    def __init__(self, chunk_bytes: int = 65536) -> None:
        self._buf = bytearray()
        self._pos = 0
        self._chunk = bytearray(chunk_bytes)

    def _fill(self, sock: socket.socket, min_bytes: int) -> None:
        while len(self._buf) - self._pos < min_bytes:
            if self._pos > 0:
                if self._pos == len(self._buf):
                    self._buf.clear()
                else:
                    del self._buf[: self._pos]
                self._pos = 0
            try:
                chunk = sock.recv(65536)
            except TimeoutError as error:
                raise SpydTimeoutError(
                    "the server did not answer within the socket timeout"
                ) from error
            except OSError as error:
                raise SpydProtocolError(
                    f"the connection failed while reading: {error}"
                ) from error
            if not chunk:
                raise SpydProtocolError("the connection closed in the middle of a frame")
            self._buf.extend(chunk)

    def read_frame_versioned(
        self, sock: socket.socket, maximum: int = DEFAULT_MAX_FRAME_BYTES
    ) -> tuple[bool, bytes]:
        self._fill(sock, HEADER_BYTES)
        magic = bytes(self._buf[self._pos : self._pos + 4])
        if magic != MAGIC and magic != MAGIC_V2:
            raise SpydProtocolError(
                "the frame does not begin with the SpydWire magic: " + magic.hex()
            )
        length, _expected = struct.unpack_from(">II", self._buf, self._pos + 4)
        if length > maximum:
            raise SpydProtocolError(
                f"a frame of {length} bytes exceeds the {maximum}-byte bound"
            )
        total = HEADER_BYTES + length
        self._fill(sock, total)
        header = bytes(self._buf[self._pos : self._pos + HEADER_BYTES])
        body = bytes(self._buf[self._pos + HEADER_BYTES : self._pos + total])
        self._pos += total
        if self._pos == len(self._buf):
            self._buf.clear()
            self._pos = 0
        is_binary, _ = decode_frame_versioned(header, body, maximum)
        return is_binary, body


def read_frame(sock: socket.socket, maximum: int = DEFAULT_MAX_FRAME_BYTES) -> dict[str, Any]:
    """Read and decode one SPD1 frame from ``sock``."""
    header = recv_exact(sock, HEADER_BYTES)
    if header[:4] != MAGIC:
        raise SpydProtocolError(
            "the frame does not begin with the SpydWire magic: " + header[:4].hex()
        )
    length = struct.unpack(">I", header[4:8])[0]
    if length > maximum:
        raise SpydProtocolError(
            f"a frame of {length} bytes exceeds the {maximum}-byte bound"
        )
    body = recv_exact(sock, length)
    return loads(decode_frame(header, body, maximum))


def write_frame(sock: socket.socket, message: dict[str, Any]) -> None:
    """Encode and send one message."""
    body = dumps(message)
    try:
        sock.sendall(encode_frame(body))
    except TimeoutError as error:
        raise SpydTimeoutError("the server did not accept a frame in time") from error
    except OSError as error:
        raise SpydProtocolError(f"the connection failed while writing: {error}") from error
