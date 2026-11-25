"""Collection DDL, additive schema sync, and drift detection.

SpydWire has no ``DESCRIBE`` statement, so there is nothing to introspect.
The ORM therefore records the definition it applied in the
``_spyd_orm_schema`` collection and compares that record with the models in
the process.  A collection created or altered outside the ORM is invisible to
this check; the record is the source of truth.
"""

from __future__ import annotations

import datetime as _dt
from dataclasses import dataclass
from typing import Any, Iterable, Optional

from ..errors import SpydQueryError, SpydSchemaError, SpydValueError
from .fields import (
    UNSET,
    Field,
    Index,
    quote_identifier,
    render_literal,
)
from .model import Model

SCHEMA_COLLECTION = "_spyd_orm_schema"
MIGRATIONS_COLLECTION = "_spyd_orm_migrations"

_SCHEMA_DDL = (
    f"create collection if not exists {quote_identifier(SCHEMA_COLLECTION)} {{"
    f" model: string(255) primary, revision: u64 not_null,"
    f" definition: json not_null, updated: timestamp not_null"
    " }"
)

_MIGRATIONS_DDL = (
    f"create collection if not exists {quote_identifier(MIGRATIONS_COLLECTION)} {{"
    f" migration: string(255) primary, checksum: string(64) not_null,"
    f" applied: timestamp not_null"
    " }"
)


@dataclass(frozen=True)
class SchemaChange:
    model: str
    action: str
    statement: str

    def __str__(self) -> str:
        return f"{self.model}: {self.action}: {self.statement}"


def field_definition(field: Field) -> dict[str, Any]:
    rendered = None
    if field.default is not UNSET:
        rendered = render_literal(field.default, field)
        if rendered is None:
            raise SpydValueError(
                f"the default of `{field.name}` has no SpydQL literal form"
            )
    return {
        "name": field.name,
        "type": field.type_ddl(),
        "nullable": field.nullable,
        "primary": field.primary,
        "auto_increment": field.auto_increment,
        "unique": field.unique,
        "encrypted": field.encrypted,
        "index": field.index,
        "default": rendered,
        "store_column": field.store_column,
    }


def model_indexes(model: type[Model]) -> list[Index]:
    """The full index set: declared indexes plus field-level index hints."""
    indexes: list[Index] = list(model._indexes)
    names = {index.name for index in indexes}
    covered = {name for index in indexes for name in index.fields}
    for field in model._fields:
        if field.name in covered:
            continue
        if field.unique:
            name = f"{field.name}_unique"
            if name in names:
                raise SpydSchemaError(f"the index name `{name}` is used twice")
            kind = "blind" if field.encrypted else field.index
            indexes.append(Index(name, (field.name,), unique=True, kind=kind))
            names.add(name)
        elif field.index is not None:
            name = f"{field.name}_index"
            if name in names:
                raise SpydSchemaError(f"the index name `{name}` is used twice")
            indexes.append(Index(name, (field.name,), kind=field.index))
            names.add(name)
    return indexes


def index_definition(index: Index) -> dict[str, Any]:
    return {
        "name": index.name,
        "fields": list(index.fields),
        "unique": index.unique,
        "kind": index.kind,
    }


def model_definition(model: type[Model]) -> dict[str, Any]:
    columnar = bool(model._fields) and all(
        field.store_column for field in model._fields
    )
    return {
        "collection": model._collection,
        "layout": "column" if columnar else "row",
        "fields": [field_definition(field) for field in model._fields],
        "indexes": [index_definition(index) for index in model_indexes(model)],
    }


def create_statements(model: type[Model]) -> list[SchemaChange]:
    items = [field.ddl(include_unique=False) for field in model._fields]
    if model._fields and all(field.store_column for field in model._fields):
        names = ", ".join(quote_identifier(field.name) for field in model._fields)
        items.append(f"store column for ({names})")
    create = (
        f"create collection if not exists {quote_identifier(model._collection)}"
        " { " + ", ".join(items) + " }"
    )
    changes = [SchemaChange(model._collection, "create collection", create)]
    for index in model_indexes(model):
        changes.append(
            SchemaChange(
                model._collection, "create index", index.ddl(model._collection)
            )
        )
    return changes


def is_idempotent_index_error(change: SchemaChange, error: Exception) -> bool:
    if change.action != "create index":
        return False
    msg = str(error).lower()
    return "exist" in msg or "defined twice" in msg


class SchemaManager:
    def __init__(self, database: Any) -> None:
        self.database = database
        self._metadata_ready = False

    # -- metadata ----------------------------------------------------------

    def ensure_metadata(self) -> None:
        if self._metadata_ready:
            return
        self.database.execute(_SCHEMA_DDL)
        self._metadata_ready = True

    def ensure_migrations(self) -> None:
        self.database.execute(_MIGRATIONS_DDL)

    def _record(self, model: type[Model]) -> Optional[dict[str, Any]]:
        return self.database.execute(
            f"{quote_identifier(SCHEMA_COLLECTION)} | get model=$1"
            " | pick revision, definition",
            [model._collection],
        ).first()

    def _store(self, model: type[Model], definition: dict[str, Any]) -> None:
        record = self._record(model)
        revision = 1 if record is None else int(record["revision"]) + 1
        self.database.execute(
            f"{quote_identifier(SCHEMA_COLLECTION)} | upsert on model"
            " { model: $1, revision: $2, definition: $3, updated: $4 }",
            [
                model._collection,
                revision,
                definition,
                _dt.datetime.now(_dt.timezone.utc),
            ],
        )

    # -- operations --------------------------------------------------------

    def create_all(self, models: Iterable[type[Model]]) -> list[SchemaChange]:
        self.ensure_metadata()
        applied: list[SchemaChange] = []
        for model in models:
            definition = model_definition(model)
            for change in create_statements(model):
                try:
                    self.database.execute(change.statement)
                except SpydQueryError as error:
                    if is_idempotent_index_error(change, error):
                        continue
                    raise
                applied.append(change)
            if self._record(model) is None:
                self._store(model, definition)
            model.bind(self.database)
        return applied

    def sync(
        self,
        models: Iterable[type[Model]],
        *,
        allow_destructive: bool = False,
    ) -> list[SchemaChange]:
        self.ensure_metadata()
        models = list(models)
        safe: list[SchemaChange] = []
        destructive: list[SchemaChange] = []
        definitions: dict[str, dict[str, Any]] = {}
        new_models: list[type[Model]] = []
        for model in models:
            desired = model_definition(model)
            definitions[model._collection] = desired
            record = self._record(model)
            if record is None:
                new_models.append(model)
                safe.extend(create_statements(model))
                continue
            existing = record.get("definition") or {}
            changes, losses = _diff(model, existing, desired)
            safe.extend(changes)
            destructive.extend(losses)
        if destructive and not allow_destructive:
            lines = "\n".join("  " + str(change) for change in destructive)
            raise SpydSchemaError(
                "the schema needs destructive changes; pass allow_destructive=True "
                "after taking a backup:\n" + lines
            )
        applied: list[SchemaChange] = []
        for change in destructive + safe:
            try:
                self.database.execute(change.statement)
            except SpydQueryError as error:
                if is_idempotent_index_error(change, error):
                    continue
                raise
            applied.append(change)
        for model in models:
            self._store(model, definitions[model._collection])
            model.bind(self.database)
        return applied

    def drop_all(
        self, models: Iterable[type[Model]], *, if_exists: bool = True
    ) -> list[SchemaChange]:
        self.ensure_metadata()
        applied = []
        for model in models:
            statement = (
                f"drop collection {'if exists ' if if_exists else ''}"
                f"{quote_identifier(model._collection)}"
            )
            self.database.execute(statement)
            self.database.execute(
                f"{quote_identifier(SCHEMA_COLLECTION)} | get model=$1 | delete",
                [model._collection],
            )
            applied.append(
                SchemaChange(model._collection, "drop collection", statement)
            )
        return applied


def _diff(
    model: type[Model],
    existing: dict[str, Any],
    desired: dict[str, Any],
) -> tuple[list[SchemaChange], list[SchemaChange]]:
    """Return (safe changes, destructive changes).

    Destructive changes run first, then safe changes; the caller gates the
    destructive list behind ``allow_destructive``.
    """
    collection = model._collection
    safe: list[SchemaChange] = []
    destructive: list[SchemaChange] = []

    if existing.get("layout", "row") != desired.get("layout", "row"):
        raise SpydSchemaError(
            f"`{collection}` is stored as {existing.get('layout', 'row')} rows and "
            f"the model asks for {desired.get('layout', 'row')} storage; a layout "
            "change needs a new collection and a copy"
        )

    existing_fields = {
        item["name"]: item for item in existing.get("fields", []) if "name" in item
    }
    desired_fields = {item["name"]: item for item in desired["fields"]}
    existing_primary = [
        name for name, item in existing_fields.items() if item.get("primary")
    ]
    desired_primary = [
        name for name, item in desired_fields.items() if item.get("primary")
    ]
    if existing_primary != desired_primary:
        raise SpydSchemaError(
            f"the primary key of `{collection}` is fixed when it is created "
            f"({existing_primary or ['_id']} -> {desired_primary or ['_id']})"
        )

    existing_indexes = {
        item["name"]: item for item in existing.get("indexes", []) if "name" in item
    }
    desired_indexes = {item["name"]: item for item in desired["indexes"]}

    changed_fields = {
        name
        for name, item in desired_fields.items()
        if name in existing_fields and existing_fields[name] != item
    }
    removed_fields = set(existing_fields) - set(desired_fields)
    rebuilt = changed_fields | removed_fields

    if rebuilt & set(desired_primary):
        raise SpydSchemaError(
            "a primary-key field cannot be dropped or changed; create a new "
            "collection and copy the rows"
        )

    dropped_indexes: set[str] = set()
    for name, item in existing_indexes.items():
        if name not in desired_indexes or set(item.get("fields", [])) & rebuilt:
            dropped_indexes.add(name)
            destructive.append(
                SchemaChange(
                    collection,
                    "drop index",
                    f"drop index {quote_identifier(name)} on "
                    f"{quote_identifier(collection)}",
                )
            )

    for name, item in desired_fields.items():
        if name not in existing_fields:
            field = model._fields_map[name]
            if (
                not field.nullable
                and field.default is UNSET
                and not field.auto_increment
            ):
                raise SpydSchemaError(
                    f"`{collection}.{name}` is not nullable, so adding it needs a "
                    "default for the rows that exist"
                )
            safe.append(
                SchemaChange(
                    collection,
                    "add field",
                    f"alter collection {quote_identifier(collection)} {{ add "
                    f"{field.ddl(include_unique=False)} }}",
                )
            )

    for name in removed_fields:
        destructive.append(
            SchemaChange(
                collection,
                "drop field",
                f"alter collection {quote_identifier(collection)} "
                f"{{ drop {quote_identifier(name)} }}",
            )
        )

    for name in changed_fields:
        field = model._fields_map[name]
        destructive.append(
            SchemaChange(
                collection,
                "drop changed field (its data is lost)",
                f"alter collection {quote_identifier(collection)} "
                f"{{ drop {quote_identifier(name)} }}",
            )
        )
        destructive.append(
            SchemaChange(
                collection,
                "recreate changed field",
                f"alter collection {quote_identifier(collection)} {{ add "
                f"{field.ddl(include_unique=False)} }}",
            )
        )

    for name, _ in desired_indexes.items():
        if name not in existing_indexes or name in dropped_indexes:
            index = next(
                index for index in model_indexes(model) if index.name == name
            )
            safe.append(
                SchemaChange(collection, "create index", index.ddl(collection))
            )
    return safe, destructive


__all__ = [
    "MIGRATIONS_COLLECTION",
    "SCHEMA_COLLECTION",
    "SchemaChange",
    "SchemaManager",
    "create_statements",
    "field_definition",
    "model_definition",
    "model_indexes",
]
