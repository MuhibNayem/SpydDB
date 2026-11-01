"""SonicQL expressions, ordering, and aggregates."""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Any, Iterable, Optional

from ..errors import SonicValueError
from .fields import BoundValue, Field, quote_identifier


class _Operand:
    """Shared comparison and boolean operators."""

    @property
    def _sql(self) -> str:  # pragma: no cover - abstract
        raise NotImplementedError

    @property
    def _values(self) -> list[BoundValue]:  # pragma: no cover - abstract
        raise NotImplementedError

    def _compare(self, operator: str, other: Any) -> "Expression":
        if other is None:
            if operator == "==":
                return Expression(f"{self._sql} is null")
            if operator == "!=":
                return Expression(f"{self._sql} is not null")
            raise SonicValueError("null only supports `==` and `!=`")
        if isinstance(other, Column):
            return Expression(
                f"{self._sql} {operator} {other._sql}", list(self._values)
            )
        if isinstance(other, Expression):
            return Expression(
                f"{self._sql} {operator} ({other.template})",
                list(self._values) + list(other.values),
            )
        field = getattr(self, "field", None)
        bound = field.bind_value(other) if isinstance(field, Field) else BoundValue(other)
        return Expression(f"{self._sql} {operator} ?", list(self._values) + [bound])

    def __eq__(self, other: Any) -> "Expression":  # type: ignore[override]
        return self._compare("==", other)

    def __ne__(self, other: Any) -> "Expression":  # type: ignore[override]
        return self._compare("!=", other)

    def __lt__(self, other: Any) -> "Expression":
        return self._compare("<", other)

    def __le__(self, other: Any) -> "Expression":
        return self._compare("<=", other)

    def __gt__(self, other: Any) -> "Expression":
        return self._compare(">", other)

    def __ge__(self, other: Any) -> "Expression":
        return self._compare(">=", other)

    def like(self, pattern: str) -> "Expression":
        return self._compare("like", pattern)

    def between(self, low: Any, high: Any) -> "Expression":
        field = getattr(self, "field", None)
        low_bound = (
            field.bind_value(low) if isinstance(field, Field) else BoundValue(low)
        )
        high_bound = (
            field.bind_value(high) if isinstance(field, Field) else BoundValue(high)
        )
        return Expression(
            f"{self._sql} between ? and ?", list(self._values) + [low_bound, high_bound]
        )

    def in_(self, values: Iterable[Any]) -> "Expression":
        items = list(values)
        if not items:
            return Expression("false")
        field = getattr(self, "field", None)
        bounds = [
            field.bind_value(item)
            if isinstance(field, Field)
            else BoundValue(item)
            for item in items
        ]
        braces = ", ".join("?" for _ in bounds)
        return Expression(f"{self._sql} in [{braces}]", list(self._values) + bounds)

    def not_in(self, values: Iterable[Any]) -> "Expression":
        return ~self.in_(values)

    def is_null(self) -> "Expression":
        return Expression(f"{self._sql} is null", list(self._values))

    def is_not_null(self) -> "Expression":
        return Expression(f"{self._sql} is not null", list(self._values))

    def asc(self, nulls: Optional[str] = None) -> "Order":
        return Order(self, descending=False, nulls=nulls)

    def desc(self, nulls: Optional[str] = None) -> "Order":
        return Order(self, descending=True, nulls=nulls)

    def nulls_first(self) -> "Order":
        return Order(self, descending=False, nulls="first")

    def nulls_last(self) -> "Order":
        return Order(self, descending=False, nulls="last")


class Column(_Operand):
    """A field accessed on a model class, for example ``User.email``."""

    __slots__ = ("field",)
    __hash__ = object.__hash__

    def __init__(self, field: Field) -> None:
        self.field = field

    @property
    def name(self) -> str:
        return self.field.name or ""

    @property
    def _sql(self) -> str:
        return quote_identifier(self.name)

    @property
    def _values(self) -> list[BoundValue]:
        return []

    def __repr__(self) -> str:
        return f"{self.field.model.__name__}.{self.name}"

    # Arithmetic ---------------------------------------------------------

    def _arithmetic(self, operator: str, other: Any) -> "Expression":
        if isinstance(other, Column):
            return Expression(f"{self._sql} {operator} {other._sql}")
        if isinstance(other, Expression):
            return Expression(f"{self._sql} {operator} ({other.template})", other.values)
        return Expression(f"{self._sql} {operator} ?", [self.field.bind_value(other)])

    def __add__(self, other: Any) -> "Expression":
        return self._arithmetic("+", other)

    def __sub__(self, other: Any) -> "Expression":
        return self._arithmetic("-", other)

    def __mul__(self, other: Any) -> "Expression":
        return self._arithmetic("*", other)

    def __truediv__(self, other: Any) -> "Expression":
        return self._arithmetic("/", other)

    def __mod__(self, other: Any) -> "Expression":
        return self._arithmetic("%", other)

    def __invert__(self) -> "Expression":
        return Expression(f"not {self._sql}")


class RawColumn(_Operand):
    """An already-rendered identifier, used for aggregate aliases."""

    __slots__ = ("name",)
    __hash__ = object.__hash__

    def __init__(self, name: str) -> None:
        self.name = name

    @property
    def _sql(self) -> str:
        return quote_identifier(self.name)

    @property
    def _values(self) -> list[BoundValue]:
        return []

    def __repr__(self) -> str:
        return f"RawColumn({self.name!r})"


class Expression(_Operand):
    """A fragment of SonicQL with ``?`` placeholders and bound values."""

    __slots__ = ("template", "values")
    __hash__ = object.__hash__

    def __init__(self, template: str, values: Optional[Iterable[BoundValue]] = None) -> None:
        self.template = template
        self.values = list(values or ())
        if self.template.count("?") != len(self.values):
            raise ValueError(
                f"the expression has {self.template.count('?')} placeholders and "
                f"{len(self.values)} values"
            )

    @property
    def _sql(self) -> str:
        return f"({self.template})"

    @property
    def _values(self) -> list[BoundValue]:
        return self.values

    def __and__(self, other: "Expression") -> "Expression":
        return Expression(
            f"({self.template}) and ({other.template})",
            self.values + other.values,
        )

    def __or__(self, other: "Expression") -> "Expression":
        return Expression(
            f"({self.template}) or ({other.template})",
            self.values + other.values,
        )

    def __invert__(self) -> "Expression":
        return Expression(f"not ({self.template})", self.values)

    def __bool__(self) -> bool:
        raise TypeError(
            "a query expression has no truth value; use &, |, and ~ to combine"
        )

    def __repr__(self) -> str:
        return f"Expression({self.template!r})"


@dataclass(frozen=True)
class Order:
    operand: _Operand
    descending: bool = False
    nulls: Optional[str] = None

    def clause(self) -> str:
        text = self.operand._sql
        text += " desc" if self.descending else " asc"
        if self.nulls is not None:
            if self.nulls not in ("first", "last"):
                raise ValueError("nulls is `first` or `last`")
            text += f" nulls {self.nulls}"
        return text

    def sql(self) -> str:
        return f"sort {self.clause()}"


@dataclass(frozen=True)
class Aggregate:
    function: str
    operand: Optional[_Operand] = None
    distinct: bool = False
    alias: Optional[str] = None

    def sql(self) -> str:
        if self.operand is None:
            inner = "*" if self.function == "count" else ""
        else:
            inner = self.operand._sql
        if self.distinct:
            if self.operand is None:
                raise SonicValueError("count(*) cannot be distinct")
            inner = "distinct " + inner
        text = f"{self.function}({inner})"
        if self.alias is not None:
            text += f" as {quote_identifier(self.alias)}"
        return text

    def as_(self, alias: str) -> "Aggregate":
        return replace(self, alias=alias)


def count(column: Any = None, *, distinct: bool = False) -> Aggregate:
    operand = column if isinstance(column, (Column, Expression)) else None
    if column is not None and operand is None:
        raise SonicValueError("count takes a column, not a literal")
    return Aggregate("count", operand, distinct=distinct)


def sum(column: Any, *, distinct: bool = False) -> Aggregate:
    return Aggregate("sum", _require_operand(column), distinct=distinct)


def avg(column: Any, *, distinct: bool = False) -> Aggregate:
    return Aggregate("avg", _require_operand(column), distinct=distinct)


def min(column: Any) -> Aggregate:
    return Aggregate("min", _require_operand(column))


def max(column: Any) -> Aggregate:
    return Aggregate("max", _require_operand(column))


def _require_operand(value: Any) -> _Operand:
    if not isinstance(value, (Column, Expression)):
        raise SonicValueError("an aggregate needs a column")
    return value


def _argument(value: Any) -> tuple[str, list[BoundValue]]:
    if isinstance(value, Column):
        return value._sql, []
    if isinstance(value, Expression):
        return f"({value.template})", value.values
    return "?", [BoundValue(value)]


def func(name: str, *arguments: Any) -> Expression:
    """Build an arbitrary SonicQL function call."""
    parts = []
    values: list[BoundValue] = []
    for argument in arguments:
        sql, bound = _argument(argument)
        parts.append(sql)
        values.extend(bound)
    return Expression(f"{name}(" + ", ".join(parts) + ")", values)


def lower(value: Any) -> Expression:
    return func("lower", value)


def upper(value: Any) -> Expression:
    return func("upper", value)


def length(value: Any) -> Expression:
    return func("length", value)


def abs(value: Any) -> Expression:  # noqa: A001 - mirrors SonicQL
    return func("abs", value)


def round(value: Any, digits: int = 0) -> Expression:  # noqa: A001
    return func("round", value, digits)


def coalesce(*values: Any) -> Expression:
    return func("coalesce", *values)


def concat(*values: Any) -> Expression:
    return func("concat", *values)


def contains(value: Any, needle: Any) -> Expression:
    return func("contains", value, needle)


def starts_with(value: Any, prefix: Any) -> Expression:
    return func("starts_with", value, prefix)


def ends_with(value: Any, suffix: Any) -> Expression:
    return func("ends_with", value, suffix)


def now() -> Expression:
    return func("now")


def raw(template: str, *values: Any) -> Expression:
    """An escape hatch for SQL fragments the builder does not model."""
    if template.count("?") != len(values):
        raise ValueError("the template has a different number of `?` placeholders")
    return Expression(
        template,
        [BoundValue(value) for value in values],
    )


class Binder:
    """Turn an expression tree into SonicQL with numbered parameters."""

    def __init__(self) -> None:
        self.parameters: list[Any] = []

    def bind(self, expression: Expression) -> str:
        parts = expression.template.split("?")
        if len(parts) - 1 != len(expression.values):
            raise ValueError("the expression placeholders and values disagree")
        chunks = [parts[0]]
        for index, part in enumerate(parts[1:]):
            bound = expression.values[index]
            self.parameters.append(bound.value)
            number = len(self.parameters)
            if bound.cast:
                chunks.append(f"cast(${number} as {bound.cast})")
            else:
                chunks.append(f"${number}")
            chunks.append(part)
        return "".join(chunks)

    def bind_value(self, value: Any, field: Optional[Field] = None) -> str:
        bound = field.bind_value(value) if field is not None else BoundValue(value)
        self.parameters.append(bound.value)
        number = len(self.parameters)
        if bound.cast:
            return f"cast(${number} as {bound.cast})"
        return f"${number}"


__all__ = [
    "Aggregate",
    "Binder",
    "Column",
    "Expression",
    "Order",
    "abs",
    "avg",
    "coalesce",
    "concat",
    "contains",
    "count",
    "ends_with",
    "func",
    "length",
    "lower",
    "max",
    "min",
    "now",
    "raw",
    "round",
    "starts_with",
    "sum",
    "upper",
]
