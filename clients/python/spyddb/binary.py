"""Canonical SpydWire v2 (``SPD2``) binary codec."""

from __future__ import annotations

import datetime as _dt
import json
import math
import struct
from decimal import Decimal as _Decimal
from decimal import localcontext
from typing import Any, Mapping, Sequence

from .errors import SpydProtocolError, SpydValueError
from .protocol import HEADER_BYTES, MAGIC, crc32c
from .values import DecimalParam, EnumName, Float32, GeoPoint, Int, Text, UInt, Vector

MAGIC_V2 = b"SPD2"
MAX_BINARY_DEPTH = 32
MAX_DECIMAL_SCALE = 38

# Request opcodes
REQ_AUTHENTICATE = 0x01
REQ_AUTHENTICATE_PASSWORD = 0x02
REQ_AUTHENTICATE_KERBEROS = 0x03
REQ_START_SCRAM = 0x04
REQ_SCRAM_PROOF = 0x05
REQ_PING = 0x10
REQ_CANCEL = 0x11
REQ_QUERY = 0x12
REQ_PREPARE_STATEMENT = 0x13
REQ_EXECUTE_PREPARED = 0x14
REQ_CLOSE_PREPARED = 0x15
REQ_USE_DATABASE = 0x16
REQ_BEGIN_TRANSACTION = 0x17
REQ_COMMIT_TRANSACTION = 0x18
REQ_ROLLBACK_TRANSACTION = 0x19

# Response opcodes
RESP_AUTHENTICATED = 0x81
RESP_SCRAM_CHALLENGE = 0x82
RESP_SCRAM_AUTHENTICATED = 0x83
RESP_PONG = 0x84
RESP_CANCELLED = 0x85
RESP_ERROR = 0x86
RESP_RESULT = 0x87
RESP_STATEMENT_PREPARED = 0x88
RESP_STATEMENT_CLOSED = 0x89
RESP_DATABASE_SELECTED = 0x8A
RESP_TRANSACTION_STATE = 0x8B
RESP_PREPARED_2PC = 0x90
RESP_DECIDED_2PC = 0x91
RESP_APPLIED_2PC = 0x92

# Value tags
VAL_NULL = 0x00
VAL_BOOL = 0x01
VAL_U8 = 0x02
VAL_U16 = 0x03
VAL_U32 = 0x04
VAL_U64 = 0x05
VAL_I8 = 0x06
VAL_I16 = 0x07
VAL_I32 = 0x08
VAL_I64 = 0x09
VAL_F32 = 0x0A
VAL_F64 = 0x0B
VAL_DECIMAL = 0x0C
VAL_STRING = 0x0D
VAL_TEXT = 0x0E
VAL_BYTES = 0x0F
VAL_TIMESTAMP = 0x10
VAL_DATE = 0x11
VAL_UUID = 0x12
VAL_JSON = 0x13
VAL_VECTOR = 0x14
VAL_GEO_POINT = 0x15
VAL_ENUM = 0x16
VAL_ARRAY = 0x17
VAL_JSON_FALLBACK = 0x18

_MIN_I128 = -(1 << 127)
_MAX_I128 = (1 << 127) - 1
_UTC = _dt.timezone.utc
_EPOCH = _dt.datetime(1970, 1, 1, tzinfo=_UTC)
_EPOCH_DATE = _dt.date(1970, 1, 1)

_PACK_U8 = struct.Struct(">B")
_PACK_I8 = struct.Struct(">b")
_PACK_U16 = struct.Struct(">H")
_PACK_I16 = struct.Struct(">h")
_PACK_U32 = struct.Struct(">I")
_PACK_I32 = struct.Struct(">i")
_PACK_U64 = struct.Struct(">Q")
_PACK_I64 = struct.Struct(">q")
_PACK_F32 = struct.Struct(">f")
_PACK_F64 = struct.Struct(">d")


class BinaryWriter:
    """Reusable single-buffer SPD2 frame builder."""

    def __init__(self, initial_capacity: int = 512) -> None:
        self._buf = bytearray(max(HEADER_BYTES + 64, initial_capacity))
        self._pos = HEADER_BYTES

    def reset(self) -> None:
        self._pos = HEADER_BYTES

    def _ensure(self, extra: int) -> None:
        needed = self._pos + extra
        if needed <= len(self._buf):
            return
        next_cap = len(self._buf) * 2
        while next_cap < needed:
            next_cap *= 2
        self._buf.extend(b"\x00" * (next_cap - len(self._buf)))

    def u8(self, value: int) -> None:
        self._ensure(1)
        _PACK_U8.pack_into(self._buf, self._pos, value & 0xFF)
        self._pos += 1

    def i8(self, value: int) -> None:
        if value < -128 or value > 127:
            raise SpydValueError(f"{value} does not fit I8")
        self._ensure(1)
        _PACK_I8.pack_into(self._buf, self._pos, value)
        self._pos += 1

    def bool(self, value: bool) -> None:
        self.u8(1 if value else 0)

    def u16(self, value: int) -> None:
        if value < 0 or value > 0xFFFF:
            raise SpydValueError(f"{value} does not fit U16")
        self._ensure(2)
        _PACK_U16.pack_into(self._buf, self._pos, value)
        self._pos += 2

    def i16(self, value: int) -> None:
        if value < -32768 or value > 32767:
            raise SpydValueError(f"{value} does not fit I16")
        self._ensure(2)
        _PACK_I16.pack_into(self._buf, self._pos, value)
        self._pos += 2

    def u32(self, value: int) -> None:
        if value < 0 or value > 0xFFFFFFFF:
            raise SpydValueError(f"{value} does not fit U32")
        self._ensure(4)
        _PACK_U32.pack_into(self._buf, self._pos, value)
        self._pos += 4

    def i32(self, value: int) -> None:
        if value < -(1 << 31) or value > (1 << 31) - 1:
            raise SpydValueError(f"{value} does not fit I32")
        self._ensure(4)
        _PACK_I32.pack_into(self._buf, self._pos, value)
        self._pos += 4

    def u64(self, value: int) -> None:
        if value < 0 or value > (1 << 64) - 1:
            raise SpydValueError(f"{value} does not fit U64")
        self._ensure(8)
        _PACK_U64.pack_into(self._buf, self._pos, value)
        self._pos += 8

    def i64(self, value: int) -> None:
        if value < -(1 << 63) or value > (1 << 63) - 1:
            raise SpydValueError(f"{value} does not fit I64")
        self._ensure(8)
        _PACK_I64.pack_into(self._buf, self._pos, value)
        self._pos += 8

    def f32(self, value: float) -> None:
        if not math.isfinite(value):
            raise SpydValueError("cannot encode NaN or infinity in Float32")
        self._ensure(4)
        _PACK_F32.pack_into(self._buf, self._pos, value)
        self._pos += 4

    def f64(self, value: float) -> None:
        if not math.isfinite(value):
            raise SpydValueError("cannot encode NaN or infinity in Float64")
        self._ensure(8)
        _PACK_F64.pack_into(self._buf, self._pos, value)
        self._pos += 8

    def bytes(self, data: bytes | bytearray | memoryview) -> None:
        raw = bytes(data) if not isinstance(data, bytes) else data
        n = len(raw)
        self.u32(n)
        self._ensure(n)
        self._buf[self._pos : self._pos + n] = raw
        self._pos += n

    def str(self, text: str) -> None:
        raw = text.encode("utf-8")
        n = len(raw)
        self.u32(n)
        self._ensure(n)
        self._buf[self._pos : self._pos + n] = raw
        self._pos += n

    def value(self, val: Any, depth: int = 0) -> None:
        if depth > MAX_BINARY_DEPTH:
            raise SpydValueError(f"parameter nesting exceeds max depth {MAX_BINARY_DEPTH}")
        if val is None:
            self.u8(VAL_NULL)
            return
        if isinstance(val, bool):
            self.u8(VAL_BOOL)
            self.bool(val)
            return
        if isinstance(val, int):
            if val >= 0:
                self.u8(VAL_U64)
                self.u64(val)
            else:
                self.u8(VAL_I64)
                self.i64(val)
            return
        if isinstance(val, float):
            self.u8(VAL_F64)
            self.f64(val)
            return
        if isinstance(val, _Decimal):
            if not val.is_finite():
                raise SpydValueError("decimal must be finite")
            sign, digits, exp = val.as_tuple()
            assert isinstance(exp, int)
            scale = -exp if exp < 0 else 0
            if exp > 0:
                val = val.quantize(_Decimal("1"))
                sign, digits, exp = val.as_tuple()
                scale = 0
            if scale > MAX_DECIMAL_SCALE:
                raise SpydValueError(f"decimal scale {scale} exceeds {MAX_DECIMAL_SCALE}")
            mantissa = int("".join(str(d) for d in digits) or "0")
            if sign:
                mantissa = -mantissa
            if mantissa < _MIN_I128 or mantissa > _MAX_I128:
                raise SpydValueError("decimal mantissa exceeds 128-bit range")
            self.u8(VAL_DECIMAL)
            self._ensure(17)
            self._buf[self._pos : self._pos + 16] = mantissa.to_bytes(16, "big", signed=True)
            self._pos += 16
            self.u8(scale)
            return
        if isinstance(val, str):
            self.u8(VAL_STRING)
            self.str(val)
            return
        if isinstance(val, (bytes, bytearray, memoryview)):
            self.u8(VAL_BYTES)
            self.bytes(val)
            return
        if isinstance(val, _dt.datetime):
            dt = val.replace(tzinfo=_UTC) if val.tzinfo is None else val
            delta = dt - _EPOCH
            micros = (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds
            self.u8(VAL_TIMESTAMP)
            self.i64(micros)
            return
        if isinstance(val, _dt.date):
            days = (val - _EPOCH_DATE).days
            self.u8(VAL_DATE)
            self.i32(days)
            return
        if isinstance(val, Text):
            self.u8(VAL_TEXT)
            self.str(val.value)
            return
        if isinstance(val, Float32):
            self.u8(VAL_F32)
            self.f32(float(val.value))
            return
        if isinstance(val, UInt):
            bits = val.bits
            n = int(val.value)
            if bits == 8:
                self.u8(VAL_U8)
                self.u8(n)
            elif bits == 16:
                self.u8(VAL_U16)
                self.u16(n)
            elif bits == 32:
                self.u8(VAL_U32)
                self.u32(n)
            elif bits == 64:
                self.u8(VAL_U64)
                self.u64(n)
            else:
                raise SpydValueError(f"{bits} is not a supported unsigned integer width")
            return
        if isinstance(val, Int):
            bits = val.bits
            n = int(val.value)
            if bits == 8:
                self.u8(VAL_I8)
                self.i8(n)
            elif bits == 16:
                self.u8(VAL_I16)
                self.i16(n)
            elif bits == 32:
                self.u8(VAL_I32)
                self.i32(n)
            elif bits == 64:
                self.u8(VAL_I64)
                self.i64(n)
            else:
                raise SpydValueError(f"{bits} is not a supported signed integer width")
            return
        if isinstance(val, Vector):
            items = [float(item) for item in val.values]
            self.u8(VAL_VECTOR)
            self.u32(len(items))
            self._ensure(4 * len(items))
            for item in items:
                self.f32(item)
            return
        if isinstance(val, GeoPoint):
            self.u8(VAL_GEO_POINT)
            self.f64(float(val.lat))
            self.f64(float(val.lng))
            return
        if isinstance(val, EnumName):
            self.u8(VAL_STRING)
            self.str(val.name)
            return
        if isinstance(val, DecimalParam):
            self.u8(VAL_STRING)
            self.str(val.as_text())
            return
        if isinstance(val, (Mapping, list, tuple)):
            encoded = json.dumps(
                val,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            )
            self.u8(VAL_JSON)
            self.str(encoded)
            return
        raise SpydValueError(f"{type(val).__name__} is not a SpydDB value")

    def finish_frame(self) -> memoryview:
        body_len = self._pos - HEADER_BYTES
        if body_len > 0xFFFFFFFF:
            raise SpydProtocolError("a frame body is larger than a u32")
        body_view = memoryview(self._buf)[HEADER_BYTES : self._pos]
        crc = crc32c(body_view)
        self._buf[0:4] = MAGIC_V2
        _PACK_U32.pack_into(self._buf, 4, body_len)
        _PACK_U32.pack_into(self._buf, 8, crc)
        return memoryview(self._buf)[: self._pos]


def encode_request_frame(
    writer: BinaryWriter, message: dict[str, Any]
) -> memoryview:
    """Encode a wire request dictionary as a complete ``SPD2`` frame."""
    writer.reset()
    kind = message.get("type")
    if kind == "authenticate":
        writer.u8(REQ_AUTHENTICATE)
        writer.str(str(message["token"]))
    elif kind == "authenticate_password":
        writer.u8(REQ_AUTHENTICATE_PASSWORD)
        writer.str(str(message["user"]))
        writer.str(str(message["password"]))
    elif kind == "start_scram":
        writer.u8(REQ_START_SCRAM)
        writer.str(str(message["user"]))
        writer.str(str(message["client_first"]))
    elif kind == "scram_proof":
        writer.u8(REQ_SCRAM_PROOF)
        writer.str(str(message["proof"]))
        writer.str(str(message["client_final"]))
    elif kind == "ping":
        writer.u8(REQ_PING)
    elif kind == "cancel":
        writer.u8(REQ_CANCEL)
        writer.u64(int(message["id"]))
    elif kind == "query":
        params: Sequence[Any] = message.get("parameters") or ()
        writer.u8(REQ_QUERY)
        writer.u64(int(message["id"]))
        writer.str(str(message["sql"]))
        writer.u32(len(params))
        for item in params:
            writer.value(item)
    elif kind == "prepare_statement":
        writer.u8(REQ_PREPARE_STATEMENT)
        writer.u64(int(message["id"]))
        writer.str(str(message["sql"]))
    elif kind == "execute_prepared":
        params = message.get("parameters") or ()
        writer.u8(REQ_EXECUTE_PREPARED)
        writer.u64(int(message["id"]))
        writer.u64(int(message["statement_id"]))
        writer.u32(len(params))
        for item in params:
            writer.value(item)
    elif kind == "close_prepared":
        writer.u8(REQ_CLOSE_PREPARED)
        writer.u64(int(message["id"]))
        writer.u64(int(message["statement_id"]))
    elif kind == "use_database":
        writer.u8(REQ_USE_DATABASE)
        writer.u64(int(message["id"]))
        writer.str(str(message["database"]))
    elif kind == "begin_transaction":
        writer.u8(REQ_BEGIN_TRANSACTION)
        writer.u64(int(message["id"]))
    elif kind == "commit_transaction":
        writer.u8(REQ_COMMIT_TRANSACTION)
        writer.u64(int(message["id"]))
    elif kind == "rollback_transaction":
        writer.u8(REQ_ROLLBACK_TRANSACTION)
        writer.u64(int(message["id"]))
    else:
        raise SpydProtocolError(f"unsupported SPD2 request type `{kind}`")
    return writer.finish_frame()


class _Reader:
    def __init__(self, data: bytes | bytearray | memoryview) -> None:
        self._mv = memoryview(data)
        self._pos = 0
        self._end = len(self._mv)

    def remaining(self) -> int:
        return self._end - self._pos

    def _take(self, n: int) -> memoryview:
        if n < 0 or self._pos + n > self._end:
            raise SpydProtocolError(
                f"truncated binary frame: need {n} bytes, have {self.remaining()}"
            )
        sl = self._mv[self._pos : self._pos + n]
        self._pos += n
        return sl

    def u8(self) -> int:
        val = _PACK_U8.unpack_from(self._mv, self._pos)[0] if self.remaining() >= 1 else None
        if val is None:
            raise SpydProtocolError("truncated binary frame reading u8")
        self._pos += 1
        return val

    def i8(self) -> int:
        if self.remaining() < 1:
            raise SpydProtocolError("truncated binary frame reading i8")
        val = _PACK_I8.unpack_from(self._mv, self._pos)[0]
        self._pos += 1
        return val

    def bool(self) -> bool:
        b = self.u8()
        if b == 0:
            return False
        if b == 1:
            return True
        raise SpydProtocolError(f"invalid boolean byte 0x{b:02x}")

    def u16(self) -> int:
        if self.remaining() < 2:
            raise SpydProtocolError("truncated binary frame reading u16")
        val = _PACK_U16.unpack_from(self._mv, self._pos)[0]
        self._pos += 2
        return val

    def i16(self) -> int:
        if self.remaining() < 2:
            raise SpydProtocolError("truncated binary frame reading i16")
        val = _PACK_I16.unpack_from(self._mv, self._pos)[0]
        self._pos += 2
        return val

    def u32(self) -> int:
        if self.remaining() < 4:
            raise SpydProtocolError("truncated binary frame reading u32")
        val = _PACK_U32.unpack_from(self._mv, self._pos)[0]
        self._pos += 4
        return val

    def i32(self) -> int:
        if self.remaining() < 4:
            raise SpydProtocolError("truncated binary frame reading i32")
        val = _PACK_I32.unpack_from(self._mv, self._pos)[0]
        self._pos += 4
        return val

    def u64(self) -> int:
        if self.remaining() < 8:
            raise SpydProtocolError("truncated binary frame reading u64")
        val = _PACK_U64.unpack_from(self._mv, self._pos)[0]
        self._pos += 8
        return val

    def i64(self) -> int:
        if self.remaining() < 8:
            raise SpydProtocolError("truncated binary frame reading i64")
        val = _PACK_I64.unpack_from(self._mv, self._pos)[0]
        self._pos += 8
        return val

    def f32(self) -> float:
        if self.remaining() < 4:
            raise SpydProtocolError("truncated binary frame reading f32")
        val = _PACK_F32.unpack_from(self._mv, self._pos)[0]
        self._pos += 4
        return val

    def f64(self) -> float:
        if self.remaining() < 8:
            raise SpydProtocolError("truncated binary frame reading f64")
        val = _PACK_F64.unpack_from(self._mv, self._pos)[0]
        self._pos += 8
        return val

    def read_count(self, min_bytes_per_item: int) -> int:
        count = self.u32()
        required = count * min_bytes_per_item
        if required > self.remaining():
            raise SpydProtocolError(
                f"declared count {count} requires {required} bytes, only {self.remaining()} remain"
            )
        return count

    def str(self) -> str:
        length = self.read_count(1)
        raw = self._take(length)
        try:
            return bytes(raw).decode("utf-8")
        except UnicodeDecodeError as error:
            raise SpydProtocolError(f"invalid UTF-8 string in binary frame: {error}") from error

    def bytes(self) -> bytes:
        length = self.read_count(1)
        return bytes(self._take(length))

    def value(self, depth: int = 0) -> Any:
        if depth > MAX_BINARY_DEPTH:
            raise SpydProtocolError(
                f"binary value nesting exceeds maximum depth {MAX_BINARY_DEPTH}"
            )
        tag = self.u8()
        if tag == VAL_NULL:
            return None
        if tag == VAL_BOOL:
            return self.bool()
        if tag == VAL_U8:
            return self.u8()
        if tag == VAL_U16:
            return self.u16()
        if tag == VAL_U32:
            return self.u32()
        if tag == VAL_U64:
            return self.u64()
        if tag == VAL_I8:
            return self.i8()
        if tag == VAL_I16:
            return self.i16()
        if tag == VAL_I32:
            return self.i32()
        if tag == VAL_I64:
            return self.i64()
        if tag == VAL_F32:
            return self.f32()
        if tag == VAL_F64:
            return self.f64()
        if tag == VAL_DECIMAL:
            mantissa = int.from_bytes(self._take(16), "big", signed=True)
            scale = self.u8()
            if scale > MAX_DECIMAL_SCALE:
                raise SpydProtocolError(
                    f"decimal scale {scale} exceeds maximum {MAX_DECIMAL_SCALE}"
                )
            with localcontext() as ctx:
                ctx.prec = 60
                return _Decimal(mantissa).scaleb(-scale)
        if tag in (VAL_STRING, VAL_TEXT):
            return self.str()
        if tag == VAL_BYTES:
            return self.bytes()
        if tag == VAL_TIMESTAMP:
            micros = self.i64()
            try:
                return _EPOCH + _dt.timedelta(microseconds=micros)
            except (OverflowError, ValueError):
                return micros
        if tag == VAL_DATE:
            days = self.i32()
            try:
                return _EPOCH_DATE + _dt.timedelta(days=days)
            except (OverflowError, ValueError):
                return days
        if tag == VAL_UUID:
            raw = bytes(self._take(16))
            h = raw.hex()
            return f"{h[0:8]}-{h[8:12]}-{h[12:16]}-{h[16:20]}-{h[20:32]}"
        if tag == VAL_JSON:
            return json.loads(self.str())
        if tag == VAL_VECTOR:
            dims = self.read_count(4)
            return [self.f32() for _ in range(dims)]
        if tag == VAL_GEO_POINT:
            return GeoPoint(lat=self.f64(), lng=self.f64())
        if tag == VAL_ENUM:
            return self.u16()
        if tag == VAL_ARRAY:
            count = self.read_count(1)
            return [self.value(depth + 1) for _ in range(count)]
        if tag == VAL_JSON_FALLBACK:
            return json.loads(self.str())
        raise SpydProtocolError(f"unknown binary value tag 0x{tag:02x}")

    def read_columns(self) -> list[dict[str, str]]:
        count = self.read_count(8)
        return [{"name": self.str(), "data_type": self.str()} for _ in range(count)]

    def ensure_eof(self) -> None:
        if self.remaining() != 0:
            raise SpydProtocolError(
                f"trailing {self.remaining()} unexpected bytes at end of binary frame"
            )


def decode_binary_response(body: bytes | bytearray | memoryview) -> dict[str, Any]:
    """Decode one ``SPD2`` binary response payload."""
    r = _Reader(body)
    opcode = r.u8()
    msg: dict[str, Any]
    if opcode == RESP_AUTHENTICATED:
        msg = {"type": "authenticated", "user": r.str()}
    elif opcode == RESP_SCRAM_CHALLENGE:
        msg = {"type": "scram_challenge", "server_first": r.str()}
    elif opcode == RESP_SCRAM_AUTHENTICATED:
        msg = {
            "type": "scram_authenticated",
            "user": r.str(),
            "server_final": r.str(),
        }
    elif opcode == RESP_PONG:
        msg = {"type": "pong"}
    elif opcode == RESP_CANCELLED:
        msg = {"type": "cancelled", "id": r.u64(), "found": r.bool()}
    elif opcode == RESP_ERROR:
        has_id = r.bool()
        err_id = r.u64() if has_id else None
        code = r.str()
        text = r.str()
        msg = {"type": "error", "id": err_id, "code": code or None, "message": text}
    elif opcode == RESP_RESULT:
        res_id = r.u64()
        affected = r.u64()
        has_msg = r.bool()
        text_msg = r.str() if has_msg else None
        columns = r.read_columns()
        row_count = r.read_count(4)
        rows = []
        for _ in range(row_count):
            cell_count = r.read_count(1)
            rows.append([r.value(0) for _ in range(cell_count)])
        msg = {
            "type": "result",
            "id": res_id,
            "affected": affected,
            "message": text_msg,
            "columns": columns,
            "rows": rows,
            "_binary_decoded": True,
        }
    elif opcode == RESP_STATEMENT_PREPARED:
        msg = {
            "type": "statement_prepared",
            "id": r.u64(),
            "statement_id": r.u64(),
            "read_only": r.bool(),
            "columns": r.read_columns(),
        }
    elif opcode == RESP_STATEMENT_CLOSED:
        msg = {
            "type": "statement_closed",
            "id": r.u64(),
            "closed": r.bool(),
        }
    elif opcode == RESP_DATABASE_SELECTED:
        msg = {
            "type": "database_selected",
            "id": r.u64(),
            "database": r.str(),
        }
    elif opcode == RESP_TRANSACTION_STATE:
        req_id = r.u64()
        raw_state = r.u8()
        if raw_state == 1:
            state = "begun"
        elif raw_state == 2:
            state = "committed"
        elif raw_state == 3:
            state = "rolled_back"
        else:
            raise SpydProtocolError(f"unknown binary transaction state {raw_state}")
        msg = {"type": "transaction_state", "id": req_id, "state": state}
    elif opcode == RESP_PREPARED_2PC:
        msg = {"type": "prepared", "transaction": r.u64()}
    elif opcode == RESP_DECIDED_2PC:
        msg = {"type": "decided", "transaction": r.u64()}
    elif opcode == RESP_APPLIED_2PC:
        msg = {"type": "applied", "transaction": r.u64()}
    else:
        raise SpydProtocolError(f"unknown binary response opcode 0x{opcode:02x}")
    r.ensure_eof()
    return msg
