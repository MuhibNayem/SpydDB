"""The immutable query builder for :class:`~spyddb.orm.model.Model`."""

from __future__ import annotations

import copy
from dataclasses import dataclass
from typing import Any, Iterable, Iterator, Optional

from ..errors import SpydMultipleResultsError, SpydNoResultError, SpydValueError
from .expression import (
    Aggregate,
    Binder,
    Column,
    Expression,
    Order,
    RawColumn,
    _Operand,
)
from .fields import quote_identifier
from .model import Model


@dataclass
class _State:
    where: Optional[Expression] = None
    orders: tuple[Order, ...] = ()
    limit: Optional[int] = None
    offset: Optional[int] = None
    projection: Optional[tuple[Column, ...]] = None
    distinct_columns: Optional[tuple[Column, ...]] = None
    all_distinct: bool = False
    group_by: tuple[Column, ...] = ()
    aggregates: tuple[Aggregate, ...] = ()


class Query:
    """A lazy SpydQL read or write against one model."""

    def __init__(self, model: type[Model], state: Optional[_State] = None) -> None:
        self.model = model
        self._state = copy.deepcopy(state) if state is not None else _State()

    def _clone(self, **changes: Any) -> "Query":
        state = copy.deepcopy(self._state)
        for key, value in changes.items():
            setattr(state, key, value)
        return Query(self.model, state)

    # -- filtering ---------------------------------------------------------

    def where(self, *expressions: Expression) -> "Query":
        if not expressions:
            raise ValueError("where needs at least one expression")
        if any(not isinstance(item, Expression) for item in expressions):
            raise TypeError("where takes expressions, for example `User.age > 18`")
        combined = expressions[0]
        for expression in expressions[1:]:
            combined = combined & expression
        if self._state.where is not None:
            combined = self._state.where & combined
        return self._clone(where=combined)

    def _where_pk(self, values: dict[str, Any]) -> "Query":
        expression = None
        for name, value in values.items():
            field = self.model._fields_map[name]
            piece = Column(field) == value
            expression = piece if expression is None else expression & piece
        return self._clone(where=expression)

    # -- shaping -----------------------------------------------------------

    def order_by(self, *orders: Any) -> "Query":
        return self._clone(orders=tuple(self._resolve_order(item) for item in orders))

    def limit(self, value: int) -> "Query":
        return self._clone(limit=_non_negative(value, "limit"))

    def offset(self, value: int) -> "Query":
        return self._clone(offset=_non_negative(value, "offset"))

    def select(self, *columns: Any) -> "Query":
        return self._clone(
            projection=tuple(_column(self.model, item) for item in columns)
        )

    def distinct(self, *columns: Any) -> "Query":
        if columns:
            chosen = tuple(_column(self.model, item) for item in columns)
            return self._clone(distinct_columns=chosen, all_distinct=False)
        return self._clone(distinct_columns=None, all_distinct=True)

    def group_by(self, *columns: Any) -> "Query":
        return self._clone(
            group_by=tuple(_column(self.model, item) for item in columns)
        )

    def aggregate(self, *aggregates: Aggregate) -> "Query":
        if any(not isinstance(item, Aggregate) for item in aggregates):
            raise TypeError("aggregate takes sum()/avg()/min()/max()/count()")
        return self._clone(aggregates=tuple(aggregates))

    # -- reads -------------------------------------------------------------

    def rows(self) -> list[dict[str, Any]]:
        sql, parameters = self._build_read()
        return self.model._db().execute(sql, parameters).dicts

    def all(self, limit: Optional[int] = None) -> list[Model]:
        if self._returns_rows_not_models:
            raise TypeError(
                "a projected or aggregated query returns dictionaries; call rows()"
            )
        query = self.limit(limit) if limit is not None else self
        sql, parameters = query._build_read()
        result = self.model._db().execute(sql, parameters)
        return [self.model.from_row(row) for row in result.rows]

    def first(self) -> Any:
        if self._returns_rows_not_models:
            rows = self.limit(1).rows()
            return rows[0] if rows else None
        rows = self.limit(1).all()
        return rows[0] if rows else None

    def one(self) -> Any:
        if self._returns_rows_not_models:
            rows = self.limit(2).rows()
            if not rows:
                raise SpydNoResultError("the query returned no row")
            if len(rows) > 1:
                raise SpydMultipleResultsError(
                    "the query returned more than one row; narrow it with where()"
                )
            return rows[0]
        rows = self.limit(2).all()
        if not rows:
            raise SpydNoResultError("the query returned no row")
        if len(rows) > 1:
            raise SpydMultipleResultsError(
                "the query returned more than one row; narrow it with where()"
            )
        return rows[0]

    def scalar(self) -> Any:
        if self._state.limit is None:
            query = self.limit(1)
        else:
            query = self
        rows = query.rows()
        if not rows:
            raise SpydNoResultError("the query returned no row")
        if len(rows[0]) != 1:
            raise SpydValueError("a scalar query returns one column")
        return next(iter(rows[0].values()))

    def count(self) -> int:
        if self._state.aggregates or self._state.group_by:
            return len(self.rows())
        sql, params = self._build_count()
        result = self.model._db().execute(sql, params)
        return int(result.scalar())

    def exists(self) -> bool:
        if self._state.aggregates or self._state.group_by:
            return bool(self.limit(1).rows())
        return self.limit(1).count() > 0

    def explain(self, analyze: bool = False) -> list[str]:
        sql, parameters = self._build_read()
        prefix = "explain analyze " if analyze else "explain "
        result = self.model._db().execute(prefix + sql, parameters)
        return [row[0] for row in result.rows]

    def iterate(self, batch_size: int = 1000) -> Iterator[Model]:
        """Yield every row in primary-key order, page by page.

        Each page is a separate statement, so a concurrent writer can move the
        window.  Use one ``all()`` when you need one consistent result.
        """
        if batch_size < 1:
            raise ValueError("batch_size is at least one")
        base = self
        if not base._state.orders:
            base = base.order_by(
                *[
                    Column(self.model._fields_map[name])
                    for name in self.model._primary_key
                ]
            )
        offset = 0
        while True:
            page = base.offset(offset).limit(batch_size).all()
            if not page:
                return
            yield from page
            if len(page) < batch_size:
                return
            offset += len(page)

    # -- writes ------------------------------------------------------------

    def _build_count(self) -> tuple[str, list[Any]]:
        binder = Binder()
        return self._prefix(binder) + " | count", binder.parameters

    def _build_update(self, values: dict[str, Any]) -> tuple[str, list[Any]]:
        if self._returns_rows_not_models:
            raise TypeError("update cannot be combined with a projection or aggregate")
        if not values:
            raise ValueError("update needs at least one field")
        binder = Binder()
        assignments = []
        for name, value in values.items():
            if name not in self.model._fields_map:
                raise TypeError(f"`{self.model.__name__}` has no field `{name}`")
            field = self.model._fields_map[name]
            if isinstance(value, (Column, Expression)):
                sql = _operand_sql(binder, value)
            else:
                field.validate(value)
                sql = binder.bind_value(value, field)
            assignments.append(f"{quote_identifier(name)}: {sql}")
        sql = self._prefix(binder) + " | set {" + ", ".join(assignments) + "}"
        return sql, binder.parameters

    def _build_delete(self) -> tuple[str, list[Any]]:
        if self._returns_rows_not_models:
            raise TypeError("delete cannot be combined with a projection or aggregate")
        binder = Binder()
        return self._prefix(binder) + " | delete", binder.parameters

    def _build_upsert(
        self, values: dict[str, Any], *, on: Iterable[str]
    ) -> tuple[str, list[Any]]:
        on = tuple(on)
        if not on:
            raise ValueError("upsert needs the key fields")
        binder = Binder()
        parts = []
        for name, value in values.items():
            if name not in self.model._fields_map:
                raise TypeError(f"`{self.model.__name__}` has no field `{name}`")
            field = self.model._fields_map[name]
            field.validate(value)
            parts.append(
                f"{quote_identifier(name)}: {binder.bind_value(value, field)}"
            )
        for name in on:
            if name not in self.model._fields_map:
                raise TypeError(f"`{self.model.__name__}` has no field `{name}`")
        keys = ", ".join(quote_identifier(name) for name in on)
        returned = ", ".join(
            quote_identifier(field.name) for field in self.model._fields
        )
        sql = (
            f"{quote_identifier(self.model._collection)}"
            f" | upsert on {keys} {{{', '.join(parts)}}}"
            f" | returning {returned}"
        )
        return sql, binder.parameters

    def update(self, **values: Any) -> int:
        sql, params = self._build_update(values)
        return self.model._db().execute(sql, params).affected

    def delete(self) -> int:
        sql, params = self._build_delete()
        return self.model._db().execute(sql, params).affected

    def insert(self, *rows: dict[str, Any]) -> list[Model]:
        return self.model._insert_many(rows)

    def upsert(self, values: dict[str, Any], *, on: Iterable[str]) -> list[Model]:
        sql, params = self._build_upsert(values, on=on)
        result = self.model._db().execute(sql, params)
        return [self.model.from_row(row) for row in result.rows]

    # -- SQL ---------------------------------------------------------------

    @property
    def _returns_rows_not_models(self) -> bool:
        return bool(
            self._state.projection is not None
            or self._state.aggregates
            or self._state.group_by
        )

    def _prefix(self, binder: Binder) -> str:
        """The row-choosing prefix shared by reads and writes."""
        sql = quote_identifier(self.model._collection)
        if self._state.where is not None:
            sql += " | where " + binder.bind(self._state.where)
        if self._state.orders:
            sql += " | sort " + ", ".join(order.clause() for order in self._state.orders)
        if self._state.offset is not None:
            sql += f" | skip {self._state.offset}"
        if self._state.limit is not None:
            sql += f" | take {self._state.limit}"
        return sql

    def _build_read(self) -> tuple[str, list[Any]]:
        if self._state.aggregates and self._state.distinct_columns is not None:
            raise TypeError("distinct cannot be combined with aggregate")
        if self._state.aggregates and self._state.all_distinct:
            raise TypeError("distinct cannot be combined with aggregate")
        if self._state.projection is not None and (
            self._state.aggregates or self._state.group_by
        ):
            raise TypeError("select cannot be combined with group_by or aggregate")
        binder = Binder()
        sql = quote_identifier(self.model._collection)
        if self._state.where is not None:
            sql += " | where " + binder.bind(self._state.where)

        if self._state.group_by:
            sql += " | group by " + ", ".join(
                column._sql for column in self._state.group_by
            )
        if self._state.aggregates:
            sql += " | agg " + ", ".join(item.sql() for item in self._state.aggregates)

        selected = self._projection()
        if self._state.all_distinct:
            if selected is not None:
                sql += " | distinct " + ", ".join(column._sql for column in selected)
            else:
                sql += " | distinct"
        elif self._state.distinct_columns:
            sql += " | distinct " + ", ".join(
                column._sql for column in self._state.distinct_columns
            )
        elif selected is not None:
            sql += " | pick " + ", ".join(column._sql for column in selected)

        if self._state.orders:
            sql += " | sort " + ", ".join(order.clause() for order in self._state.orders)
        if self._state.offset is not None:
            sql += f" | skip {self._state.offset}"
        if self._state.limit is not None:
            sql += f" | take {self._state.limit}"
        return sql, binder.parameters

    def _projection(self) -> Optional[tuple[Column, ...]]:
        if self._state.projection is not None:
            return self._state.projection
        if self._state.aggregates or self._state.group_by:
            return None
        return tuple(Column(field) for field in self.model._fields)

    def _resolve_order(self, value: Any) -> Order:
        if isinstance(value, Order):
            return value
        if isinstance(value, Column):
            return value.asc()
        if isinstance(value, str):
            descending = value.startswith("-")
            name = value[1:] if descending else value
            if name in self.model._fields_map:
                operand: _Operand = Column(self.model._fields_map[name])
            else:
                operand = RawColumn(name)
            return Order(operand, descending=descending)
        raise TypeError("order_by takes a column, its name, or an Order")

    def __repr__(self) -> str:
        try:
            sql, parameters = self._build_read()
        except Exception:  # noqa: BLE001 - a repr never raises
            return "Query()"
        return f"Query({sql!r}, parameters={parameters!r})"


def _non_negative(value: Any, what: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(f"{what} is a non-negative integer")
    return value


def _column(model: type[Model], value: Any) -> Column:
    if isinstance(value, Column):
        return value
    if isinstance(value, str):
        if value not in model._fields_map:
            raise TypeError(f"`{model.__name__}` has no field `{value}`")
        return Column(model._fields_map[value])
    raise TypeError("a column is a model field or its name")


def _operand_sql(binder: Binder, operand: _Operand) -> str:
    if isinstance(operand, Column):
        return operand._sql
    if isinstance(operand, Expression):
        return binder.bind(operand)
    raise TypeError("a value is a column fragment")


__all__ = ["Query"]
