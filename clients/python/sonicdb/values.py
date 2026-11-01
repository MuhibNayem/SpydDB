"""The SonicDB value model.

SonicWire transports values as serde's externally tagged representation::

    {"U64": 2}
    {"String": "Ada"}
    {"Decimal": {"mantissa": 1999, "scale": 2}}
    {"Bytes": [222, 173, 190, 239]}
    {"Timestamp": 1700000000000000}     # microseconds since the Unix epoch
    {"Date": 19723}                     # days since 1970-01-01
    {"Json": {"any": "document"}}
    {"Vector": [0.1, 0.2]}
    {"GeoPoint": {"lat": 23.81, "lng": 90.41}}
    {"Enum": 0}                         # 0-based variant index
    "Null"                              # NULL is a string, not JSON null

The module converts between that representation and native Python values.  It
also parses the Rust ``Debug`` rendering that the server uses for
``columns[].data_type``, for example ``String { max_len: Some(160) }``.

Protocol limitation: a ``Decimal`` parameter cannot be sent as
``{"Decimal": ...}``.  The server decodes requests through serde's internally
tagged enum buffer, which has no ``i128`` representation and rejects the frame.
Send the value as text and cast it in SonicQL instead::

    client.execute("t | insert { price: cast($1 as decimal(10, 2)) }", ["19.99"])

The ORM does this automatically for :class:`sonicdb.orm.Decimal` fields.
"""

from __future__ import annotations

import datetime as _dt
import json
import math
from dataclasses import dataclass
from decimal import Decimal as _Decimal
from decimal import localcontext
from typing import Any, Iterable, Mapping, Optional

from .errors import SonicProtocolError, SonicUnsupportedError, SonicValueError

_UTC = _dt.timezone.utc
_EPOCH = _dt.datetime(1970, 1, 1, tzinfo=_UTC)
_EPOCH_DATE = _dt.date(1970, 1, 1)


# ---------------------------------------------------------------------------
# Explicit parameter wrappers
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Text:
    """Force the ``Text`` variant (unbounded text) instead of ``String``."""

    value: str


@dataclass(frozen=True)
class Float32:
    """Force the ``F32`` variant."""

    value: float


@dataclass(frozen=True)
class UInt:
    """Force an unsigned width, for example ``UInt(7, bits=16)``."""

    value: int
    bits: int = 64


@dataclass(frozen=True)
class Int:
    """Force a signed width, for example ``Int(-7, bits=32)``."""

    value: int
    bits: int = 64


@dataclass(frozen=True)
class Vector:
    """A dense ``vector(n)`` parameter."""

    values: Iterable[float]


@dataclass(frozen=True)
class GeoPoint:
    """A WGS-84 point in degrees."""

    lat: float
    lng: float


@dataclass(frozen=True)
class EnumName:
    """An enum parameter by variant name.

    The server also accepts ``{"Enum": index}``; the name is safer because it
    does not depend on declaration order.
    """

    name: str


@dataclass(frozen=True)
class DecimalParam:
    """A decimal encoded as text for an explicit ``cast(...)`` in SonicQL."""

    value: str | _Decimal
    precision: int
    scale: int

    def as_text(self) -> str:
        return format(_Decimal(self.value), "f")

    def cast(self, placeholder: str) -> str:
        """Return ``cast(placeholder as decimal(p, s))``."""
        return f"cast({placeholder} as decimal({self.precision}, {self.scale}))"


_INT_RANGES = {
    "U8": (0, 2**8 - 1),
    "U16": (0, 2**16 - 1),
    "U32": (0, 2**32 - 1),
    "U64": (0, 2**64 - 1),
    "I8": (-(2**7), 2**7 - 1),
    "I16": (-(2**15), 2**15 - 1),
    "I32": (-(2**31), 2**31 - 1),
    "I64": (-(2**63), 2**63 - 1),
}


def _int_tag(value: int, kind: str) -> dict[str, int]:
    low, high = _INT_RANGES[kind]
    if not low <= value <= high:
        raise SonicValueError(f"{value} does not fit {kind}")
    return {kind: value}


def encode_parameter(value: Any) -> Any:
    """Encode one Python value as a SonicWire ``Value``."""
    if value is None:
        return "Null"
    if isinstance(value, bool):
        return {"Bool": value}
    if isinstance(value, int):
        if value >= 0:
            return _int_tag(value, "U64")
        return _int_tag(value, "I64")
    if isinstance(value, float):
        if not math.isfinite(value):
            raise SonicValueError("JSON cannot carry NaN or infinity")
        return {"F64": value}
    if isinstance(value, _Decimal):
        raise SonicUnsupportedError(
            "SonicDB cannot decode a Decimal parameter at the protocol layer; "
            "send its text and cast it in the statement, for example "
            "`t | insert { price: cast($1 as decimal(10, 2)) }`, or use the ORM"
        )
    if isinstance(value, str):
        return {"String": value}
    if isinstance(value, (bytes, bytearray, memoryview)):
        return {"Bytes": list(bytes(value))}
    if isinstance(value, _dt.datetime):
        return {"Timestamp": _micros(value)}
    if isinstance(value, _dt.date):
        return {"Date": _days(value)}
    if isinstance(value, Text):
        return {"Text": value.value}
    if isinstance(value, Float32):
        if not math.isfinite(value.value):
            raise SonicValueError("JSON cannot carry NaN or infinity")
        return {"F32": value.value}
    if isinstance(value, UInt):
        kind = f"U{value.bits}"
        if kind not in _INT_RANGES:
            raise SonicValueError(f"{value.bits} is not a supported integer width")
        return _int_tag(int(value.value), kind)
    if isinstance(value, Int):
        kind = f"I{value.bits}"
        if kind not in _INT_RANGES:
            raise SonicValueError(f"{value.bits} is not a supported integer width")
        return _int_tag(int(value.value), kind)
    if isinstance(value, Vector):
        values = [float(item) for item in value.values]
        if not all(math.isfinite(item) for item in values):
            raise SonicValueError("a vector cannot carry NaN or infinity")
        return {"Vector": values}
    if isinstance(value, GeoPoint):
        return {"GeoPoint": {"lat": float(value.lat), "lng": float(value.lng)}}
    if isinstance(value, EnumName):
        return {"String": value.name}
    if isinstance(value, DecimalParam):
        return {"String": value.as_text()}
    if isinstance(value, Mapping):
        return {"Json": _json_document(value)}
    if isinstance(value, (list, tuple)):
        return {"Json": _json_document(value)}
    raise SonicValueError(f"{type(value).__name__} is not a SonicDB value")


def _json_document(value: Any) -> Any:
    """Convert a Python document into JSON-compatible data."""
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise SonicValueError("JSON cannot carry NaN or infinity")
        return value
    if isinstance(value, _Decimal):
        return str(value)
    if isinstance(value, (bytes, bytearray, memoryview)):
        return list(bytes(value))
    if isinstance(value, (_dt.datetime, _dt.date)):
        return value.isoformat()
    if isinstance(value, Mapping):
        document = {}
        for key, item in value.items():
            if not isinstance(key, str):
                raise SonicValueError("a JSON document needs string keys")
            document[key] = _json_document(item)
        return document
    if isinstance(value, (list, tuple)):
        return [_json_document(item) for item in value]
    raise SonicValueError(f"{type(value).__name__} is not JSON-compatible")


def decode_value(value: Any) -> Any:
    """Decode one wire ``Value`` into a native Python value."""
    if value == "Null":
        return None
    if not isinstance(value, dict) or len(value) != 1:
        raise SonicProtocolError(f"not a SonicDB value: {value!r}")
    (tag, payload), = value.items()
    if tag in _INT_RANGES:
        if isinstance(payload, bool) or not isinstance(payload, int):
            raise SonicProtocolError(f"{tag} carries {payload!r}")
        return payload
    if tag == "Bool":
        return bool(payload)
    if tag == "F32":
        import struct

        return struct.unpack("f", struct.pack("f", float(payload)))[0]
    if tag == "F64":
        return float(payload)
    if tag == "Decimal":
        with localcontext() as context:
            context.prec = 60
            return _Decimal(int(payload["mantissa"])).scaleb(-int(payload["scale"]))
    if tag in ("String", "Text"):
        return str(payload)
    if tag == "Bytes":
        return bytes(int(item) for item in payload)
    if tag == "Timestamp":
        return _from_micros(int(payload))
    if tag == "Date":
        return _from_days(int(payload))
    if tag == "Json":
        return payload
    if tag == "Vector":
        return [float(item) for item in payload]
    if tag == "GeoPoint":
        return GeoPoint(lat=float(payload["lat"]), lng=float(payload["lng"]))
    if tag == "Enum":
        return int(payload)
    raise SonicProtocolError(f"unknown SonicDB value tag `{tag}`")


def _micros(value: _dt.datetime) -> int:
    if value.tzinfo is None:
        value = value.replace(tzinfo=_UTC)
    delta = value - _EPOCH
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


def _days(value: _dt.date) -> int:
    return (value - _EPOCH_DATE).days


def _from_micros(value: int) -> Any:
    try:
        return _EPOCH + _dt.timedelta(microseconds=value)
    except (OverflowError, ValueError):
        return value


def _from_days(value: int) -> Any:
    try:
        return _EPOCH_DATE + _dt.timedelta(days=value)
    except (OverflowError, ValueError):
        return value


# ---------------------------------------------------------------------------
# Column types
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ColumnType:
    """A parsed ``columns[].data_type`` or a DDL type."""

    kind: str
    precision: Optional[int] = None
    scale: Optional[int] = None
    max_len: Optional[int] = None
    dimensions: Optional[int] = None
    variants: tuple[str, ...] = ()

    @property
    def is_enum(self) -> bool:
        return self.kind == "Enum"

    def to_ddl(self) -> str:
        """Return the SonicQL spelling of the type."""
        if self.kind == "Decimal":
            if self.precision is None or self.scale is None:
                raise SonicValueError("decimal needs precision and scale")
            return f"decimal({self.precision}, {self.scale})"
        if self.kind == "String":
            return "string" if self.max_len is None else f"string({self.max_len})"
        if self.kind == "Vector":
            if self.dimensions is None:
                raise SonicValueError("vector needs a dimension count")
            return f"vector({self.dimensions})"
        if self.kind == "Enum":
            return "enum(" + ", ".join(_quote(item) for item in self.variants) + ")"
        if self.kind == "GeoPoint":
            return "geo_point"
        if self.kind == "GeoPolygon":
            return "geo_polygon"
        return self.kind.lower()

    def enum_variant(self, index: int) -> Any:
        if 0 <= index < len(self.variants):
            return self.variants[index]
        return index


class _TypeParser:
    def __init__(self, source: str) -> None:
        self.source = source
        self.position = 0

    def parse(self) -> ColumnType:
        kind = self.identifier()
        named = {}
        if self.peek() == "{":
            self.take("{")
            while True:
                self.skip_space()
                if self.peek() == "}":
                    self.take("}")
                    break
                key = self.identifier()
                self.take(":")
                named[key] = self.value()
                self.skip_space()
                if self.peek() == ",":
                    self.take(",")
        self.skip_space()
        if self.position != len(self.source):
            raise SonicProtocolError(
                f"the type `{self.source}` has trailing text at {self.position}"
            )
        try:
            if kind == "Decimal":
                return ColumnType(
                    kind,
                    precision=int(named["precision"]),
                    scale=int(named["scale"]),
                )
            if kind == "String":
                maximum = named.get("max_len")
                return ColumnType(
                    kind, max_len=None if maximum is None else int(maximum)
                )
            if kind == "Vector":
                return ColumnType(kind, dimensions=int(named["dimensions"]))
            if kind == "Enum":
                return ColumnType(
                    kind, variants=tuple(str(item) for item in named["variants"])
                )
        except (KeyError, TypeError, ValueError) as error:
            raise SonicProtocolError(
                f"the type `{self.source}` is incomplete: {error}"
            ) from error
        return ColumnType(kind)

    def value(self) -> Any:
        self.skip_space()
        if self.source.startswith("Some(", self.position):
            self.position += len("Some(")
            inner = self.value()
            self.take(")")
            return inner
        if self.source.startswith("None", self.position):
            self.position += 4
            return None
        if self.peek() == "[":
            self.take("[")
            items = []
            while True:
                self.skip_space()
                if self.peek() == "]":
                    self.take("]")
                    return items
                if self.peek() == '"':
                    items.append(self.string())
                else:
                    items.append(self.identifier())
                self.skip_space()
                if self.peek() == ",":
                    self.take(",")
        if self.peek() == '"':
            return self.string()
        start = self.position
        while self.position < len(self.source) and (
            self.source[self.position].isdigit() or self.source[self.position] == "-"
        ):
            self.position += 1
        if start != self.position:
            return int(self.source[start:self.position])
        return self.identifier()

    def identifier(self) -> str:
        self.skip_space()
        start = self.position
        while self.position < len(self.source) and (
            self.source[self.position].isalnum() or self.source[self.position] == "_"
        ):
            self.position += 1
        if start == self.position:
            raise SonicProtocolError(
                f"expected a name in `{self.source}` at {self.position}"
            )
        return self.source[start:self.position]

    def string(self) -> str:
        self.take('"')
        out = []
        while True:
            if self.position >= len(self.source):
                raise SonicProtocolError(f"an unterminated string in `{self.source}`")
            character = self.source[self.position]
            self.position += 1
            if character == '"':
                return "".join(out)
            if character != "\\":
                out.append(character)
                continue
            escape = self.source[self.position]
            self.position += 1
            mapping = {
                "n": "\n",
                "r": "\r",
                "t": "\t",
                "0": "\0",
                "\\": "\\",
                '"': '"',
                "'": "'",
            }
            if escape in mapping:
                out.append(mapping[escape])
            elif escape == "u" and self.source.startswith("{", self.position):
                end = self.source.index("}", self.position)
                out.append(chr(int(self.source[self.position + 1:end], 16)))
                self.position = end + 1
            else:
                out.append(escape)

    def skip_space(self) -> None:
        while self.position < len(self.source) and self.source[self.position].isspace():
            self.position += 1

    def peek(self) -> str:
        self.skip_space()
        if self.position >= len(self.source):
            return ""
        return self.source[self.position]

    def take(self, text: str) -> None:
        self.skip_space()
        if not self.source.startswith(text, self.position):
            raise SonicProtocolError(
                f"expected `{text}` in the type `{self.source}` at {self.position}"
            )
        self.position += len(text)


def parse_type(source: str) -> ColumnType:
    """Parse a type in Rust ``Debug`` or SonicQL spelling."""
    if not source or not source.strip():
        raise SonicProtocolError("a column has no data type")
    return _TypeParser(source).parse()


def _quote(text: str) -> str:
    escaped = (
        text.replace("\\", "\\\\")
        .replace('"', '\\"')
        .replace("\n", "\\n")
        .replace("\r", "\\r")
        .replace("\t", "\\t")
        .replace("\0", "\\0")
    )
    return f'"{escaped}"'


def decode_row(
    row: Iterable[Any], columns: Iterable[ColumnType]
) -> tuple[Any, ...]:
    """Decode one row with its column types (enums become variant names)."""
    values = []
    for value, column in zip(row, columns):
        decoded = decode_value(value)
        if column.is_enum and isinstance(decoded, int):
            decoded = column.enum_variant(decoded)
        values.append(decoded)
    return tuple(values)


def json_dumps(value: Any) -> str:
    """A canonical JSON encoding used for schema fingerprints."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
