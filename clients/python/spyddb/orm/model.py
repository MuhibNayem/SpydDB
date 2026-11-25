"""Declarative models backed by a SpydDB collection."""

from __future__ import annotations

from typing import Any, ClassVar, Iterable, Optional

from ..errors import SpydError, SpydValueError
from .fields import Field, Index, UInt64, UNSET
from .expression import Binder, Column

_registry: dict[str, type["Model"]] = {}
_default_database: Any = None


def set_default_database(database: Any) -> None:
    """Set the database that unbound models use."""
    global _default_database
    _default_database = database


def get_default_database() -> Any:
    return _default_database


def registered_models() -> dict[str, type["Model"]]:
    return dict(_registry)


class ModelMeta(type):
    def __new__(
        mcls,
        name: str,
        bases: tuple[type, ...],
        namespace: dict[str, Any],
        **kwargs: Any,
    ) -> "ModelMeta":
        abstract = bool(namespace.get("__abstract__", False)) or name == "Model"
        inherited: dict[str, Field] = {}
        for base in bases:
            inheritable = getattr(base, "_fields_map", None)
            if inheritable:
                inherited.update(inheritable)
        declared = [
            (key, value)
            for key, value in namespace.items()
            if isinstance(value, Field)
        ]
        cls = super().__new__(mcls, name, bases, namespace)
        fields: dict[str, Field] = dict(inherited)
        for key, field in declared:
            if key in fields and fields[key] is not field:
                raise TypeError(f"`{name}` redeclares the inherited field `{key}`")
            if any(
                hasattr(base, key) and not isinstance(getattr(base, key), Field)
                for base in bases
            ):
                raise TypeError(
                    f"`{key}` collides with a model method; choose another field name"
                )
            fields[key] = field
        if not fields and not abstract:
            raise TypeError(f"`{name}` declares no fields")
        for order, field in enumerate(fields.values()):
            field._order = order
        primary = [key for key, field in fields.items() if field.primary]
        if not primary and not abstract:
            implicit = UInt64(primary=True, auto_increment=True)
            implicit.bind("_id", cls, 0)
            setattr(cls, "_id", implicit)
            fields = {"_id": implicit, **fields}
        increments = [key for key, field in fields.items() if field.auto_increment]
        if len(increments) > 1:
            raise TypeError(f"`{name}` declares more than one auto_increment field")
        if increments and len(primary) > 1:
            raise TypeError(
                "an auto_increment field has to be the whole primary key"
            )
        cls._fields_map = fields
        cls._fields = list(fields.values())
        cls._primary_key = tuple(
            key for key, field in fields.items() if field.primary
        )
        collection = namespace.get("__collection__")
        if collection is None:
            collection = name.lower()
        if not isinstance(collection, str) or not collection:
            raise TypeError("__collection__ has to be a name")
        cls._collection = collection
        declared_indexes = list(namespace.get("__indexes__", ()))
        declared_indexes.extend(
            value for value in namespace.values() if isinstance(value, Index)
        )
        cls._indexes = tuple(declared_indexes)
        for index in cls._indexes:
            if not isinstance(index, Index):
                raise TypeError("__indexes__ holds Index values")
            for item in index.fields:
                if item not in fields:
                    raise TypeError(
                        f"the index `{index.name}` names an unknown field `{item}`"
                    )
        cls._abstract = abstract
        if not abstract:
            _registry[collection] = cls
        return cls


class Model(metaclass=ModelMeta):
    """Base class for declarative models.

    A model maps one collection.  Field order is definition order and is also
    the order used for ``returning`` and row construction.  A model without a
    primary key gets the same implicit ``_id: u64 auto_increment`` that the
    server would add.
    """

    __abstract__ = True

    _collection: ClassVar[str]
    _fields: ClassVar[list[Field]]
    _fields_map: ClassVar[dict[str, Field]]
    _primary_key: ClassVar[tuple[str, ...]]
    _indexes: ClassVar[tuple[Index, ...]]
    _database: ClassVar[Any] = None

    def __init__(self, **values: Any) -> None:
        unknown = set(values) - set(self._fields_map)
        if unknown:
            raise TypeError(
                f"`{type(self).__name__}` has no field "
                + ", ".join(sorted(unknown))
            )
        object.__setattr__(self, "_data", {})
        object.__setattr__(self, "_dirty", set())
        object.__setattr__(self, "_new", True)
        for key, value in values.items():
            field = self._fields_map[key]
            field.validate(value)
            self._data[key] = value
            self._dirty.add(key)

    # -- database binding --------------------------------------------------

    @classmethod
    def bind(cls, database: Any) -> type["Model"]:
        """Use ``database`` for this model's statements."""
        cls._database = database
        return cls

    @classmethod
    def _db(cls) -> Any:
        database = cls._database or get_default_database()
        if database is None:
            raise SpydError(
                "the model is not bound to a database; call "
                "`database.register(Model)` or `Database.connect(..., models=[...])`"
            )
        return database

    # -- construction ------------------------------------------------------

    @classmethod
    def from_row(cls, row: Iterable[Any]) -> "Model":
        values = list(row)
        if len(values) != len(cls._fields):
            raise SpydValueError(
                f"`{cls.__name__}` has {len(cls._fields)} fields and the row has "
                f"{len(values)}"
            )
        instance = cls.__new__(cls)
        object.__setattr__(instance, "_data", {})
        object.__setattr__(instance, "_dirty", set())
        object.__setattr__(instance, "_new", False)
        for field, value in zip(cls._fields, values):
            instance._data[field.name] = field.cast(value)
        return instance

    @classmethod
    def from_dict(cls, values: dict[str, Any]) -> "Model":
        return cls.from_row([values.get(field.name) for field in cls._fields])

    def to_dict(self) -> dict[str, Any]:
        return {field.name: self._data.get(field.name) for field in self._fields}

    def to_json(self) -> str:
        import json

        from ..values import json_dumps

        return json_dumps(
            {
                key: (value.isoformat() if hasattr(value, "isoformat") else str(value))
                for key, value in self.to_dict().items()
            }
        )

    # -- primary key -------------------------------------------------------

    def primary_key(self) -> dict[str, Any]:
        values = {}
        for name in self._primary_key:
            value = self._data.get(name)
            values[name] = value
        return values

    def _require_primary_key(self) -> dict[str, Any]:
        values = self.primary_key()
        missing = [name for name, value in values.items() if value is None]
        if missing:
            raise SpydValueError(
                "the primary key is incomplete: " + ", ".join(missing)
            )
        return values

    # -- CRUD --------------------------------------------------------------

    @classmethod
    def query(cls) -> Any:
        from .query import Query

        return Query(cls)

    @classmethod
    def where(cls, expression: Any) -> Any:
        return cls.query().where(expression)

    @classmethod
    def all(cls, limit: Optional[int] = None) -> list["Model"]:
        return cls.query().all(limit)

    @classmethod
    def first(cls) -> Optional["Model"]:
        return cls.query().first()

    @classmethod
    def one(cls) -> "Model":
        return cls.query().one()

    @classmethod
    def count(cls) -> int:
        return cls.query().count()

    @classmethod
    def get(cls, **primary_key: Any) -> Optional["Model"]:
        if set(primary_key) != set(cls._primary_key):
            raise ValueError(
                f"the primary key of `{cls.__name__}` is "
                + ", ".join(cls._primary_key)
            )
        return cls.query()._where_pk(primary_key).first()

    @classmethod
    def find(cls, value: Any) -> Optional["Model"]:
        if len(cls._primary_key) != 1:
            raise ValueError(
                f"`{cls.__name__}` has a composite primary key; use get(**pk)"
            )
        return cls.get(**{cls._primary_key[0]: value})

    @classmethod
    def require(cls, **primary_key: Any) -> "Model":
        from ..errors import SpydNoResultError

        instance = cls.get(**primary_key)
        if instance is None:
            raise SpydNoResultError(
                f"`{cls.__name__}` has no row with that primary key"
            )
        return instance

    @classmethod
    def create(cls, **values: Any) -> "Model":
        return cls._insert_one(values)

    @classmethod
    def bulk_create(
        cls, rows: Iterable[dict[str, Any]], *, chunk_size: int = 500
    ) -> list["Model"]:
        return cls._insert_many(rows, chunk_size=chunk_size)

    @classmethod
    def upsert(
        cls,
        values: Any,
        *,
        on: Optional[Iterable[str]] = None,
    ) -> "Model":
        from .query import Query

        if isinstance(values, Model):
            instance = values
            values = {
                key: value
                for key, value in instance._data.items()
                if key in instance._dirty or not instance._new
            }
        if on is None:
            on = cls._primary_key
        rows = Query(cls).upsert(values, on=tuple(on))
        return rows[0]

    def save(self) -> "Model":
        if self._new or any(self._data.get(name) is None for name in self._primary_key):
            inserted = type(self)._insert_one(
                {
                    field.name: self._data[field.name]
                    for field in self._fields
                    if field.name in self._data
                }
            )
            return self._apply_fresh(inserted)
        return self._update_self()

    def delete(self) -> int:
        sql, params = self._build_delete_sql()
        result = type(self)._db().execute(sql, params)
        object.__setattr__(self, "_new", True)
        return result.affected

    def refresh(self) -> "Model":
        current = type(self).require(**self._require_primary_key())
        return self._apply_fresh(current)

    def _apply_fresh(self, fresh: "Model") -> "Model":
        object.__setattr__(self, "_data", dict(fresh._data))
        self._dirty.clear()
        object.__setattr__(self, "_new", False)
        return self

    def _build_delete_sql(self) -> tuple[str, list[Any]]:
        binder = Binder()
        clauses = []
        for name, value in self._require_primary_key().items():
            field = self._fields_map[name]
            clauses.append(f"{_quoted(field)} == {binder.bind_value(value, field)}")
        sql = f"{_collection(self)} | where " + " and ".join(clauses) + " | delete"
        return sql, binder.parameters

    # -- internal ----------------------------------------------------------

    @classmethod
    def _insert_one(cls, values: dict[str, Any]) -> "Model":
        rows = cls._insert_many([values])
        return rows[0]

    @classmethod
    def _build_insert_chunks(
        cls, rows: Iterable[dict[str, Any]], *, chunk_size: int = 500
    ) -> list[tuple[str, list[Any]]]:
        materialized = [dict(row) for row in rows]
        if not materialized:
            return []
        for row in materialized:
            unknown = set(row) - set(cls._fields_map)
            if unknown:
                raise TypeError(
                    f"`{cls.__name__}` has no field " + ", ".join(sorted(unknown))
                )
            for key, value in row.items():
                cls._fields_map[key].validate(value)
        returned = ", ".join(_quoted(field) for field in cls._fields)
        batches: list[tuple[str, list[Any]]] = []
        for start in range(0, len(materialized), chunk_size):
            chunk = materialized[start:start + chunk_size]
            binder = Binder()
            documents = []
            for row in chunk:
                parts = []
                for field in cls._fields:
                    if field.name not in row:
                        continue
                    value = row[field.name]
                    if value is None and field.auto_increment:
                        continue
                    parts.append(
                        f"{_quoted(field)}: {binder.bind_value(value, field)}"
                    )
                documents.append("{" + ", ".join(parts) + "}")
            body = documents[0] if len(documents) == 1 else "[" + ", ".join(documents) + "]"
            sql = f"{_collection(cls)} | insert {body} | returning {returned}"
            batches.append((sql, binder.parameters))
        return batches

    @classmethod
    def _insert_many(
        cls, rows: Iterable[dict[str, Any]], *, chunk_size: int = 500
    ) -> list["Model"]:
        batches = cls._build_insert_chunks(rows, chunk_size=chunk_size)
        if not batches:
            return []
        db = cls._db()
        created: list[Model] = []
        for sql, params in batches:
            result = db.execute(sql, params)
            for row in result.rows:
                created.append(cls.from_row(row))
        return created

    def _build_update_self_sql(self) -> Optional[tuple[str, list[Any]]]:
        primary = self._require_primary_key()
        binder = Binder()
        where = []
        for name, value in primary.items():
            field = self._fields_map[name]
            where.append(f"{_quoted(field)} == {binder.bind_value(value, field)}")
        assignments = []
        for field in self._fields:
            if field.primary:
                continue
            if field.name not in self._data:
                continue
            assignments.append(
                f"{_quoted(field)}: {binder.bind_value(self._data[field.name], field)}"
            )
        if not assignments:
            return None
        returned = ", ".join(_quoted(field) for field in self._fields)
        sql = (
            f"{_collection(self)} | where " + " and ".join(where)
            + " | set {" + ", ".join(assignments) + "}"
            + f" | returning {returned}"
        )
        return sql, binder.parameters

    def _update_self(self) -> "Model":
        built = self._build_update_self_sql()
        if built is None:
            return self
        sql, params = built
        result = self._db().execute(sql, params)
        if not result.rows:
            from ..errors import SpydNoResultError

            raise SpydNoResultError(
                f"`{type(self).__name__}` no longer exists at that primary key"
            )
        fresh = type(self).from_row(result.rows[0])
        return self._apply_fresh(fresh)

    # -- dunder ------------------------------------------------------------

    def __eq__(self, other: Any) -> bool:
        if type(self) is not type(other):
            return NotImplemented
        mine = self.primary_key()
        theirs = other.primary_key()
        return bool(mine) and mine == theirs

    def __hash__(self) -> int:
        return hash((type(self).__name__, tuple(self.primary_key().items())))

    def __repr__(self) -> str:
        values = ", ".join(
            f"{key}={value!r}" for key, value in self._data.items()
        )
        return f"{type(self).__name__}({values})"


def _quoted(field: Field) -> str:
    from .fields import quote_identifier

    return quote_identifier(field.name)


def _collection(model: Any) -> str:
    from .fields import quote_identifier

    return quote_identifier(model._collection)


__all__ = [
    "Column",
    "Model",
    "ModelMeta",
    "get_default_database",
    "registered_models",
    "set_default_database",
]
