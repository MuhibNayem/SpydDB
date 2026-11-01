"""Declarative field types and DDL rendering."""

from __future__ import annotations

import datetime as _dt
import math
import re
from dataclasses import dataclass
from decimal import Decimal as _Decimal
from decimal import InvalidOperation
from typing import Any, Iterable, Optional

from ..errors import SonicValueError
from ..values import ColumnType, DecimalParam, GeoPoint as GeoPointValue

UNSET = object()


class _Now:
    def __repr__(self) -> str:
        return "NOW"


NOW = _Now()


@dataclass(frozen=True)
class BoundValue:
    """An encoded value plus an optional SonicQL cast for its placeholder."""

    value: Any
    cast: Optional[str] = None


def quote_identifier(name: str) -> str:
    """Quote a collection or field name with backticks."""
    if not name:
        raise ValueError("an identifier cannot be empty")
    if len(name.encode("utf-8")) > 255:
        raise ValueError(f"the identifier `{name}` is longer than 255 bytes")
    if any(ord(character) < 0x20 for character in name):
        raise ValueError("an identifier cannot hold a control character")
    return "`" + name.replace("`", "``") + "`"


def quote_string(value: str) -> str:
    """Render a SonicQL string literal."""
    if "\n" in value or "\r" in value:
        raise SonicValueError("a SonicQL literal cannot span lines")
    escaped = (
        value.replace("\\", "\\\\")
        .replace('"', '\\"')
        .replace("\t", "\\t")
        .replace("\0", "\\0")
    )
    return f'"{escaped}"'


def render_literal(value: Any, field: "Field") -> Optional[str]:
    """Render a DDL default, or return ``None`` when it is not a literal."""
    if isinstance(value, _Now):
        return "now()"
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            return None
        return repr(value)
    if isinstance(value, _Decimal):
        return format(value, "f")
    if isinstance(value, str):
        return quote_string(value)
    if isinstance(value, _dt.datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=_dt.timezone.utc)
        return quote_string(
            value.astimezone(_dt.timezone.utc)
            .replace(tzinfo=None)
            .isoformat(timespec="microseconds")
            + "Z"
        )
    if isinstance(value, _dt.date):
        return quote_string(value.isoformat())
    return None


_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class Field:
    """One column of a collection."""

    kind = "Field"
    data_type: ColumnType

    def __init__(
        self,
        data_type: ColumnType,
        *,
        primary: bool = False,
        auto_increment: bool = False,
        nullable: bool = True,
        unique: bool = False,
        encrypted: bool = False,
        index: Optional[str] = None,
        default: Any = UNSET,
        store_column: bool = False,
    ) -> None:
        if auto_increment:
            primary = True
        if primary:
            nullable = False
        if primary and encrypted:
            raise ValueError("an encrypted field cannot be a primary key")
        if index is not None and index not in ("btree", "hash", "blind"):
            raise ValueError("an index kind is btree, hash, or blind")
        if index == "blind" and not encrypted:
            raise ValueError("a blind index needs an encrypted field")
        if index in ("btree", "hash") and encrypted:
            raise ValueError("an encrypted field can only use a blind index")
        self.data_type = data_type
        self.primary = primary
        self.auto_increment = auto_increment
        self.nullable = nullable
        self.unique = unique
        self.encrypted = encrypted
        self.index = index
        self.default = default
        self.store_column = store_column
        self.name: Optional[str] = None
        self.model: Any = None
        self._order = 0

    # -- binding -----------------------------------------------------------

    def bind(self, name: str, model: Any, order: int) -> None:
        if not _IDENTIFIER.match(name):
            raise ValueError(
                f"`{name}` is not a valid Python/collection field name; use a "
                "regular identifier"
            )
        if self.name is not None:
            raise ValueError(f"the field `{name}` is already bound")
        self.name = name
        self.model = model
        self._order = order

    def __get__(self, instance: Any, owner: Any = None) -> Any:
        if instance is None:
            from .expression import Column

            return Column(self)
        return instance._data.get(self.name)

    def __set__(self, instance: Any, value: Any) -> None:
        self.validate(value)
        instance._data[self.name] = value
        instance._dirty.add(self.name)

    def __set_name__(self, owner: Any, name: str) -> None:
        if self.name is None:
            self.bind(name, owner, getattr(self, "_order", 0))

    # -- values ------------------------------------------------------------

    def validate(self, value: Any) -> None:
        if value is None:
            if not self.nullable and not self.auto_increment:
                raise SonicValueError(f"`{self.name}` cannot be null")
            return
        if isinstance(self, String) and not isinstance(value, str):
            raise SonicValueError(f"`{self.name}` needs a string")
        if isinstance(self, Text) and not isinstance(value, str):
            raise SonicValueError(f"`{self.name}` needs a string")
        if isinstance(self, Bytes) and not isinstance(
            value, (bytes, bytearray, memoryview)
        ):
            raise SonicValueError(f"`{self.name}` needs bytes")
        if isinstance(self, (UInt8, UInt16, UInt32, UInt64, Int8, Int16, Int32, Int64)):
            if isinstance(value, bool) or not isinstance(value, int):
                raise SonicValueError(f"`{self.name}` needs an integer")
            low, high = _INT_RANGES[self.data_type.kind]
            if not low <= value <= high:
                raise SonicValueError(f"{value} does not fit {self.data_type.kind}")
        if isinstance(self, (Float32, Float64)):
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise SonicValueError(f"`{self.name}` needs a number")
            if not math.isfinite(float(value)):
                raise SonicValueError("SonicDB cannot store NaN or infinity")
        if isinstance(self, Decimal):
            if isinstance(value, bool) or not isinstance(value, (int, float, _Decimal)):
                raise SonicValueError(f"`{self.name}` needs a decimal")
            try:
                parsed = _Decimal(str(value))
            except InvalidOperation as error:
                raise SonicValueError(f"`{self.name}` needs a decimal") from error
            if not parsed.is_finite():
                raise SonicValueError("SonicDB cannot store NaN or infinity")
            digits = len(parsed.as_tuple().digits)
            exponent = parsed.as_tuple().exponent
            if isinstance(exponent, int) and -exponent > self.scale:
                if parsed != parsed.quantize(_Decimal(1).scaleb(-self.scale)):
                    raise SonicValueError(
                        f"`{self.name}` keeps {self.scale} digits after the point"
                    )
            if digits > self.precision:
                raise SonicValueError(
                    f"`{self.name}` holds at most {self.precision} digits"
                )
        if isinstance(self, Timestamp) and not isinstance(
            value, (_dt.datetime, _dt.date, int, str)
        ):
            raise SonicValueError(f"`{self.name}` needs a datetime")
        if isinstance(self, Date) and not isinstance(value, (_dt.date, int, str)):
            raise SonicValueError(f"`{self.name}` needs a date")
        if isinstance(self, Vector):
            values = list(value)
            if len(values) != self.dimensions:
                raise SonicValueError(
                    f"`{self.name}` needs exactly {self.dimensions} dimensions"
                )
        if isinstance(self, Enum):
            if isinstance(value, bool):
                raise SonicValueError(f"`{self.name}` needs an enum variant")
            if isinstance(value, int) and not 0 <= value < len(self.variants):
                raise SonicValueError(
                    f"`{self.name}` has no variant at index {value}"
                )
            if isinstance(value, str) and value not in self.variants:
                raise SonicValueError(
                    f"`{value}` is not one of {self.variants!r}"
                )
            if not isinstance(value, (int, str)):
                raise SonicValueError(f"`{self.name}` needs an enum variant")
        if isinstance(self, GeoPoint) and not isinstance(value, GeoPointValue):
            raise SonicValueError(f"`{self.name}` needs a GeoPoint value")

    def bind_value(self, value: Any) -> BoundValue:
        """Encode a value for a placeholder, adding a cast for decimals."""
        if value is None:
            return BoundValue(None)
        if isinstance(self, Decimal):
            text = format(_Decimal(str(value)), "f")
            return BoundValue(text, f"decimal({self.precision}, {self.scale})")
        return BoundValue(value)

    def cast(self, value: Any) -> Any:
        """Turn a decoded wire value into this field's Python representation."""
        return value

    def python_default(self) -> Any:
        if self.default is UNSET:
            return None
        if isinstance(self.default, _Now):
            return _dt.datetime.now(_dt.timezone.utc)
        return self.default

    # -- DDL ---------------------------------------------------------------

    def type_ddl(self) -> str:
        return self.data_type.to_ddl()

    def ddl(self, *, include_unique: bool = True, include_default: bool = True) -> str:
        parts = [f"{quote_identifier(self.name)}: {self.type_ddl()}"]
        if self.primary:
            parts.append("primary")
        if self.auto_increment:
            parts.append("auto_increment")
        if not self.nullable and not self.primary:
            parts.append("not_null")
        if self.unique and include_unique and not self.encrypted:
            parts.append("unique")
        if self.encrypted:
            parts.append("encrypted")
        if include_default and self.default is not UNSET:
            rendered = render_literal(self.default, self)
            if rendered is None:
                raise SonicValueError(
                    f"the default of `{self.name}` is not a literal; use NOW or a "
                    "scalar value"
                )
            parts.append(f"default {rendered}")
        return " ".join(parts)

    def __repr__(self) -> str:
        return f"{type(self).__name__}({self.name!r})"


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


class Bool(Field):
    def __init__(self, **kwargs: Any) -> None:
        super().__init__(ColumnType("Bool"), **kwargs)


class _Integer(Field):
    kind_name = "I64"

    def __init__(self, **kwargs: Any) -> None:
        super().__init__(ColumnType(self.kind_name), **kwargs)


class UInt8(_Integer):
    kind_name = "U8"


class UInt16(_Integer):
    kind_name = "U16"


class UInt32(_Integer):
    kind_name = "U32"


class UInt64(_Integer):
    kind_name = "U64"


class Int8(_Integer):
    kind_name = "I8"


class Int16(_Integer):
    kind_name = "I16"


class Int32(_Integer):
    kind_name = "I32"


class Int64(_Integer):
    kind_name = "I64"


class Float32(Field):
    def __init__(self, **kwargs: Any) -> None:
        super().__init__(ColumnType("F32"), **kwargs)


class Float64(Field):
    def __init__(self, **kwargs: Any) -> None:
        super().__init__(ColumnType("F64"), **kwargs)


class Decimal(Field):
    def __init__(self, precision: int, scale: int, **kwargs: Any) -> None:
        if not 1 <= precision <= 38:
            raise ValueError("decimal precision is 1..38")
        if not 0 <= scale <= precision:
            raise ValueError("decimal scale is 0..precision")
        self.precision = precision
        self.scale = scale
        super().__init__(
            ColumnType("Decimal", precision=precision, scale=scale), **kwargs
        )


class String(Field):
    def __init__(self, max_len: Optional[int] = None, **kwargs: Any) -> None:
        if max_len is not None and max_len < 1:
            raise ValueError("string length is at least one byte")
        self.max_len = max_len
        super().__init__(ColumnType("String", max_len=max_len), **kwargs)
        self._max_len = max_len

    def validate(self, value: Any) -> None:
        super().validate(value)
        if value is not None and self._max_len is not None:
            if len(str(value).encode("utf-8")) > self._max_len:
                raise SonicValueError(
                    f"`{self.name}` holds at most {self._max_len} bytes"
                )


class Text(Field):
    def __init__(self, **kwargs: Any) -> None:
        super().__init__(ColumnType("Text"), **kwargs)


class Bytes(Field):
    def __init__(self, **kwargs: Any) -> None:
        super().__init__(ColumnType("Bytes"), **kwargs)


class Timestamp(Field):
    def __init__(self, **kwargs: Any) -> None:
        super().__init__(ColumnType("Timestamp"), **kwargs)


class Date(Field):
    def __init__(self, **kwargs: Any) -> None:
        super().__init__(ColumnType("Date"), **kwargs)


class Json(Field):
    def __init__(self, **kwargs: Any) -> None:
        super().__init__(ColumnType("Json"), **kwargs)


class Vector(Field):
    def __init__(self, dimensions: int, **kwargs: Any) -> None:
        if dimensions < 1:
            raise ValueError("a vector needs at least one dimension")
        self.dimensions = dimensions
        super().__init__(ColumnType("Vector", dimensions=dimensions), **kwargs)


class Enum(Field):
    def __init__(self, *variants: str, **kwargs: Any) -> None:
        if not variants:
            raise ValueError("an enum needs at least one variant")
        if len(set(variants)) != len(variants):
            raise ValueError("enum variants are unique")
        self.variants = tuple(variants)
        super().__init__(ColumnType("Enum", variants=self.variants), **kwargs)

    def cast(self, value: Any) -> Any:
        if isinstance(value, int) and not isinstance(value, bool):
            if 0 <= value < len(self.variants):
                return self.variants[value]
        return value


class GeoPoint(Field):
    def __init__(self, **kwargs: Any) -> None:
        super().__init__(ColumnType("GeoPoint"), **kwargs)

    def bind_value(self, value: Any) -> BoundValue:
        if isinstance(value, GeoPointValue):
            return BoundValue(value)
        return super().bind_value(value)


@dataclass(frozen=True)
class Index:
    """A secondary index declared on a model."""

    name: str
    fields: tuple[str, ...]
    unique: bool = False
    kind: Optional[str] = None

    def __init__(
        self,
        name: str,
        fields: Iterable[str],
        *,
        unique: bool = False,
        kind: Optional[str] = None,
    ) -> None:
        object.__setattr__(self, "name", name)
        object.__setattr__(self, "fields", tuple(fields))
        object.__setattr__(self, "unique", unique)
        object.__setattr__(self, "kind", kind)
        if kind is not None and kind not in ("btree", "hash", "blind"):
            raise ValueError("an index kind is btree, hash, or blind")

    def ddl(self, collection: str) -> str:
        parts = ["create"]
        if self.unique:
            parts.append("unique")
        parts.append("index")
        parts.append(quote_identifier(self.name))
        parts.append("on")
        parts.append(quote_identifier(collection))
        parts.append("(" + ", ".join(quote_identifier(item) for item in self.fields) + ")")
        if self.kind is not None:
            parts.append(f"using {self.kind}")
        return " ".join(parts)


__all__ = [
    "NOW",
    "UNSET",
    "Bool",
    "BoundValue",
    "Bytes",
    "Date",
    "Decimal",
    "Enum",
    "Field",
    "Float32",
    "Float64",
    "GeoPoint",
    "GeoPointValue",
    "Index",
    "Int16",
    "Int32",
    "Int64",
    "Int8",
    "Json",
    "String",
    "Text",
    "Timestamp",
    "UInt16",
    "UInt32",
    "UInt64",
    "UInt8",
    "Vector",
    "quote_identifier",
    "quote_string",
    "render_literal",
]
