"""Asynchronous ORM facade: AsyncDatabase, AsyncQuery, AsyncSchemaManager, AsyncMigrator."""

from __future__ import annotations

import contextvars
import datetime as _dt
from contextlib import asynccontextmanager
from dataclasses import replace
from typing import Any, AsyncIterator, Iterable, Optional, Sequence

from ..async_client import AsyncClient, AsyncPool, _ConnectContext
from ..client import ConnectionOptions, PreparedStatement, Result
from ..errors import (
    SpydMultipleResultsError,
    SpydNoResultError,
    SpydSchemaError,
    SpydUnsupportedError,
    SpydValueError,
)
from .expression import Aggregate, Column
from .fields import quote_identifier
from .migrations import Migration, _check_duplicates
from .model import Model, registered_models
from .query import Query
from .schema import (
    _MIGRATIONS_DDL,
    _SCHEMA_DDL,
    MIGRATIONS_COLLECTION,
    SCHEMA_COLLECTION,
    SchemaChange,
    _diff,
    create_statements,
    is_idempotent_index_error,
    model_definition,
)


class AsyncQuery:
    """Lazy SpydQL query bound to an :class:`AsyncDatabase` for non-blocking execution."""

    def __init__(
        self,
        model: type[Model],
        database: "AsyncDatabase",
        sync_query: Optional[Query] = None,
    ) -> None:
        self.model = model
        self._db = database
        self._sync = sync_query if sync_query is not None else Query(model)

    def _wrap(self, next_sync: Query) -> "AsyncQuery":
        return AsyncQuery(self.model, self._db, next_sync)

    # -- chaining ----------------------------------------------------------

    def where(self, *expressions: Any) -> "AsyncQuery":
        return self._wrap(self._sync.where(*expressions))

    def _where_pk(self, values: dict[str, Any]) -> "AsyncQuery":
        return self._wrap(self._sync._where_pk(values))

    def order_by(self, *orders: Any) -> "AsyncQuery":
        return self._wrap(self._sync.order_by(*orders))

    def limit(self, value: int) -> "AsyncQuery":
        return self._wrap(self._sync.limit(value))

    def offset(self, value: int) -> "AsyncQuery":
        return self._wrap(self._sync.offset(value))

    def select(self, *columns: Any) -> "AsyncQuery":
        return self._wrap(self._sync.select(*columns))

    def distinct(self, *columns: Any) -> "AsyncQuery":
        return self._wrap(self._sync.distinct(*columns))

    def group_by(self, *columns: Any) -> "AsyncQuery":
        return self._wrap(self._sync.group_by(*columns))

    def aggregate(self, *aggregates: Aggregate) -> "AsyncQuery":
        return self._wrap(self._sync.aggregate(*aggregates))

    # -- async reads -------------------------------------------------------

    async def rows(self) -> list[dict[str, Any]]:
        sql, parameters = self._sync._build_read()
        result = await self._db.execute(sql, parameters)
        return result.dicts

    async def all(self, limit: Optional[int] = None) -> list[Model]:
        if self._sync._returns_rows_not_models:
            raise TypeError(
                "a projected or aggregated query returns dictionaries; call rows()"
            )
        target = self._sync.limit(limit) if limit is not None else self._sync
        sql, parameters = target._build_read()
        result = await self._db.execute(sql, parameters)
        return [self.model.from_row(row) for row in result.rows]

    async def first(self) -> Any:
        if self._sync._returns_rows_not_models:
            rows = await self.limit(1).rows()
            return rows[0] if rows else None
        rows = await self.limit(1).all()
        return rows[0] if rows else None

    async def one(self) -> Any:
        rows = await (self.limit(2).rows() if self._sync._returns_rows_not_models else self.limit(2).all())
        if not rows:
            raise SpydNoResultError("the query returned no row")
        if len(rows) > 1:
            raise SpydMultipleResultsError(
                "the query returned more than one row; narrow it with where()"
            )
        return rows[0]

    async def scalar(self) -> Any:
        target = self.limit(1) if self._sync._state.limit is None else self
        rows = await target.rows()
        if not rows:
            raise SpydNoResultError("the query returned no row")
        if len(rows[0]) != 1:
            raise SpydValueError("a scalar query returns one column")
        return next(iter(rows[0].values()))

    async def count(self) -> int:
        if self._sync._state.aggregates or self._sync._state.group_by:
            return len(await self.rows())
        sql, params = self._sync._build_count()
        result = await self._db.execute(sql, params)
        return int(result.scalar())

    async def exists(self) -> bool:
        if self._sync._state.aggregates or self._sync._state.group_by:
            return bool(await self.limit(1).rows())
        return (await self.limit(1).count()) > 0

    async def explain(self, analyze: bool = False) -> list[str]:
        sql, parameters = self._sync._build_read()
        prefix = "explain analyze " if analyze else "explain "
        result = await self._db.execute(prefix + sql, parameters)
        return [row[0] for row in result.rows]

    async def iterate(self, batch_size: int = 1000) -> AsyncIterator[Model]:
        """Yield rows asynchronously page by page in primary-key order."""
        if batch_size < 1:
            raise ValueError("batch_size is at least one")
        base = self
        if not base._sync._state.orders:
            base = base.order_by(
                *[
                    Column(self.model._fields_map[name])
                    for name in self.model._primary_key
                ]
            )
        offset = 0
        while True:
            page = await base.offset(offset).limit(batch_size).all()
            if not page:
                return
            for item in page:
                yield item
            if len(page) < batch_size:
                return
            offset += len(page)

    async def prepare(self) -> PreparedStatement:
        """Prepare this query template on the server for repeated ``SPD2`` execution."""
        sql, _ = self._sync._build_read()
        return await self._db.prepare(sql)

    # -- async writes ------------------------------------------------------

    async def update(self, **values: Any) -> int:
        sql, params = self._sync._build_update(values)
        result = await self._db.execute(sql, params)
        return result.affected

    async def delete(self) -> int:
        sql, params = self._sync._build_delete()
        result = await self._db.execute(sql, params)
        return result.affected

    async def insert(self, *rows: dict[str, Any]) -> list[Model]:
        return await self._db.bulk_create(self.model, rows)

    async def upsert(
        self, values: dict[str, Any], *, on: Iterable[str]
    ) -> list[Model]:
        sql, params = self._sync._build_upsert(values, on=on)
        result = await self._db.execute(sql, params)
        return [self.model.from_row(row) for row in result.rows]

    def __repr__(self) -> str:
        return f"Async{self._sync!r}"


class AsyncSchemaManager:
    """Asynchronous DDL, drift detection, and additive sync manager."""

    def __init__(self, database: "AsyncDatabase") -> None:
        self.database = database
        self._metadata_ready = False

    async def ensure_metadata(self) -> None:
        if self._metadata_ready:
            return
        await self.database.execute(_SCHEMA_DDL)
        self._metadata_ready = True

    async def ensure_migrations(self) -> None:
        await self.database.execute(_MIGRATIONS_DDL)

    async def _record(self, model: type[Model]) -> Optional[dict[str, Any]]:
        result = await self.database.execute(
            f"{quote_identifier(SCHEMA_COLLECTION)} | get model=$1"
            " | pick revision, definition",
            [model._collection],
        )
        return result.first()

    async def _store(self, model: type[Model], definition: dict[str, Any]) -> None:
        record = await self._record(model)
        revision = 1 if record is None else int(record["revision"]) + 1
        await self.database.execute(
            f"{quote_identifier(SCHEMA_COLLECTION)} | upsert on model"
            " { model: $1, revision: $2, definition: $3, updated: $4 }",
            [
                model._collection,
                revision,
                definition,
                _dt.datetime.now(_dt.timezone.utc),
            ],
        )

    async def create_all(self, models: Iterable[type[Model]]) -> list[SchemaChange]:
        await self.ensure_metadata()
        applied: list[SchemaChange] = []
        for model in models:
            definition = model_definition(model)
            for change in create_statements(model):
                try:
                    await self.database.execute(change.statement)
                except Exception as error:
                    if is_idempotent_index_error(change, error):
                        continue
                    raise
                applied.append(change)
            if (await self._record(model)) is None:
                await self._store(model, definition)
        return applied

    async def sync(
        self,
        models: Iterable[type[Model]],
        *,
        allow_destructive: bool = False,
    ) -> list[SchemaChange]:
        await self.ensure_metadata()
        models = list(models)
        safe: list[SchemaChange] = []
        destructive: list[SchemaChange] = []
        definitions: dict[str, dict[str, Any]] = {}
        for model in models:
            desired = model_definition(model)
            definitions[model._collection] = desired
            record = await self._record(model)
            if record is None:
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
                await self.database.execute(change.statement)
            except Exception as error:
                if is_idempotent_index_error(change, error):
                    continue
                raise
            applied.append(change)
        for model in models:
            await self._store(model, definitions[model._collection])
        return applied

    async def drop_all(
        self, models: Iterable[type[Model]], *, if_exists: bool = True
    ) -> list[SchemaChange]:
        await self.ensure_metadata()
        applied = []
        for model in models:
            statement = (
                f"drop collection {'if exists ' if if_exists else ''}"
                f"{quote_identifier(model._collection)}"
            )
            await self.database.execute(statement)
            await self.database.execute(
                f"{quote_identifier(SCHEMA_COLLECTION)} | get model=$1 | delete",
                [model._collection],
            )
            applied.append(
                SchemaChange(model._collection, "drop collection", statement)
            )
        return applied


class AsyncMigrator:
    """Asynchronous forward/reverse migration runner with SHA-256 verification."""

    def __init__(self, database: "AsyncDatabase") -> None:
        self.database = database
        self._schema = AsyncSchemaManager(database)

    async def _ensure(self) -> None:
        await self._schema.ensure_migrations()

    async def applied(self) -> dict[str, str]:
        await self._ensure()
        result = await self.database.execute(
            f"{quote_identifier(MIGRATIONS_COLLECTION)}"
            " | sort migration | pick migration, checksum"
        )
        return {row["migration"]: row["checksum"] for row in result.dicts}

    async def status(self, migrations: Iterable[Migration]) -> list[tuple[str, bool]]:
        applied = await self.applied()
        return [(migration.id, migration.id in applied) for migration in migrations]

    async def up(
        self,
        migrations: Iterable[Migration],
        *,
        target: Optional[str] = None,
    ) -> list[str]:
        migrations = list(migrations)
        _check_duplicates(migrations)
        applied = await self.applied()
        ran = []
        for migration in migrations:
            if migration.id in applied:
                if applied[migration.id] != migration.checksum:
                    raise SpydSchemaError(
                        f"migration `{migration.id}` changed after it was applied "
                        f"(recorded {applied[migration.id][:12]}, now "
                        f"{migration.checksum[:12]})"
                    )
                if target is not None and migration.id == target:
                    break
                continue
            if not migration.up:
                raise SpydSchemaError(f"migration `{migration.id}` has no statements")
            for statement in migration.up:
                await self.database.execute(statement)
            await self.database.execute(
                f"{quote_identifier(MIGRATIONS_COLLECTION)} | insert"
                " { migration: $1, checksum: $2, applied: $3 }",
                [
                    migration.id,
                    migration.checksum,
                    _dt.datetime.now(_dt.timezone.utc),
                ],
            )
            ran.append(migration.id)
            if target is not None and migration.id == target:
                break
        return ran

    async def down(
        self,
        migrations: Iterable[Migration],
        *,
        steps: int = 1,
    ) -> list[str]:
        if steps < 1:
            raise ValueError("steps is at least one")
        migrations = list(migrations)
        _check_duplicates(migrations)
        applied = await self.applied()
        reversible = [item for item in migrations if item.id in applied]
        ran = []
        for migration in reversed(reversible[-steps:]):
            if not migration.down:
                raise SpydSchemaError(
                    f"migration `{migration.id}` has no rollback statements"
                )
            for statement in migration.down:
                await self.database.execute(statement)
            await self.database.execute(
                f"{quote_identifier(MIGRATIONS_COLLECTION)} | get migration=$1"
                " | delete",
                [migration.id],
            )
            ran.append(migration.id)
        return ran


class AsyncDatabase:
    """Asynchronous ORM handle backed by :class:`~spyddb.async_client.AsyncPool`."""

    def __init__(
        self,
        target: AsyncClient | AsyncPool | ConnectionOptions | str | None = None,
        *,
        models: Iterable[type[Model]] = (),
        max_idle: int = 8,
        pool_size: Optional[int] = None,
        **options: Any,
    ) -> None:
        self._client: Optional[AsyncClient] = None
        self._pool: Optional[AsyncPool] = None
        self._owns = False
        self._tx_client: contextvars.ContextVar[Optional[AsyncClient]] = (
            contextvars.ContextVar(f"spyddb_async_tx_{id(self)}", default=None)
        )
        if isinstance(target, AsyncClient):
            self._client = target
        elif isinstance(target, AsyncPool):
            self._pool = target
        else:
            if isinstance(target, str):
                parsed = ConnectionOptions.parse(target)
                if options:
                    parsed = replace(parsed, **options)
            elif isinstance(target, ConnectionOptions):
                parsed = replace(target, **options) if options else target
            elif target is None:
                parsed = ConnectionOptions(**options)
            else:
                raise TypeError(
                    "an async database needs an AsyncClient, AsyncPool, URL, or options"
                )
            self._pool = AsyncPool(
                parsed, max_idle=max_idle, max_size=pool_size
            )
            self._owns = True
        self._schema = AsyncSchemaManager(self)
        self._models = list(models)

    @classmethod
    def connect(
        cls,
        url: Optional[str] = None,
        *,
        models: Iterable[type[Model]] = (),
        **options: Any,
    ) -> "AsyncDatabase":
        """Create an :class:`AsyncDatabase` with a lazy asyncio pool."""
        return cls(url, models=models, **options)

    # -- connections -------------------------------------------------------

    @asynccontextmanager
    async def connection(self) -> AsyncIterator[AsyncClient]:
        tx_client = self._tx_client.get()
        if tx_client is not None:
            yield tx_client
            return
        if self._client is not None:
            yield self._client
            return
        assert self._pool is not None
        async with self._pool.checkout() as client:
            yield client

    async def execute(
        self, sql: str, parameters: Optional[Sequence[Any]] = None
    ) -> Result:
        async with self.connection() as client:
            return await client.execute(sql, parameters or [])

    async def prepare(self, sql: str) -> PreparedStatement:
        async with self.connection() as client:
            return await client.prepare(sql)

    async def execute_prepared(
        self,
        statement: PreparedStatement | int,
        parameters: Optional[Sequence[Any]] = None,
        *,
        timeout: Optional[float] = None,
    ) -> Result:
        async with self.connection() as client:
            return await client.execute_prepared(
                statement, parameters or [], timeout=timeout
            )

    async def close_prepared(self, statement: PreparedStatement | int) -> bool:
        async with self.connection() as client:
            return await client.close_prepared(statement)

    async def ping(self) -> None:
        async with self.connection() as client:
            await client.ping()

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator["AsyncDatabase"]:
        """Run statements inside a task-scoped interactive SpydDB transaction."""
        if self._tx_client.get() is not None:
            raise SpydUnsupportedError("nested transactions are not supported")
        async with self.connection() as client:
            await client.begin()
            token = self._tx_client.set(client)
            try:
                yield self
            except BaseException:
                try:
                    await client.rollback()
                except BaseException:
                    client._abort_now()
                raise
            else:
                await client.commit()
            finally:
                self._tx_client.reset(token)

    # -- models & queries --------------------------------------------------

    def register(self, *models: type[Model]) -> "AsyncDatabase":
        for model in models:
            if model not in self._models:
                self._models.append(model)
        return self

    def models(
        self, models: Optional[Iterable[type[Model]]] = None
    ) -> list[type[Model]]:
        if models is not None:
            return list(models)
        if self._models:
            return list(self._models)
        return [
            model
            for model in registered_models().values()
            if not getattr(model, "_abstract", False)
        ]

    def query(self, model: type[Model]) -> AsyncQuery:
        return AsyncQuery(model, self)

    async def create(self, model: type[Model], **values: Any) -> Model:
        rows = await self.bulk_create(model, [values])
        return rows[0]

    async def bulk_create(
        self,
        model: type[Model],
        rows: Iterable[dict[str, Any]],
        *,
        chunk_size: int = 500,
    ) -> list[Model]:
        batches = model._build_insert_chunks(rows, chunk_size=chunk_size)
        if not batches:
            return []
        created: list[Model] = []
        for sql, params in batches:
            result = await self.execute(sql, params)
            for row in result.rows:
                created.append(model.from_row(row))
        return created

    async def get(self, model: type[Model], **primary_key: Any) -> Optional[Model]:
        if set(primary_key) != set(model._primary_key):
            raise ValueError(
                f"the primary key of `{model.__name__}` is "
                + ", ".join(model._primary_key)
            )
        return await self.query(model)._where_pk(primary_key).first()

    async def find(self, model: type[Model], value: Any) -> Optional[Model]:
        if len(model._primary_key) != 1:
            raise ValueError(
                f"`{model.__name__}` has a composite primary key; use get(**pk)"
            )
        return await self.get(model, **{model._primary_key[0]: value})

    async def require(self, model: type[Model], **primary_key: Any) -> Model:
        instance = await self.get(model, **primary_key)
        if instance is None:
            raise SpydNoResultError(
                f"`{model.__name__}` has no row with that primary key"
            )
        return instance

    async def save(self, instance: Model) -> Model:
        model = type(instance)
        if instance._new or any(
            instance._data.get(name) is None for name in model._primary_key
        ):
            inserted = await self.create(
                model,
                **{
                    field.name: instance._data[field.name]
                    for field in model._fields
                    if field.name in instance._data
                },
            )
            return instance._apply_fresh(inserted)
        built = instance._build_update_self_sql()
        if built is None:
            return instance
        sql, params = built
        result = await self.execute(sql, params)
        if not result.rows:
            raise SpydNoResultError(
                f"`{model.__name__}` no longer exists at that primary key"
            )
        return instance._apply_fresh(model.from_row(result.rows[0]))

    async def upsert(
        self,
        model: type[Model],
        values: Any,
        *,
        on: Optional[Iterable[str]] = None,
    ) -> Model:
        if isinstance(values, Model):
            instance = values
            values = {
                key: value
                for key, value in instance._data.items()
                if key in instance._dirty or not instance._new
            }
        if on is None:
            on = model._primary_key
        rows = await self.query(model).upsert(values, on=tuple(on))
        return rows[0]

    async def delete(self, instance: Model) -> int:
        sql, params = instance._build_delete_sql()
        result = await self.execute(sql, params)
        object.__setattr__(instance, "_new", True)
        return result.affected

    async def refresh(self, instance: Model) -> Model:
        current = await self.require(type(instance), **instance._require_primary_key())
        return instance._apply_fresh(current)

    # -- schema ------------------------------------------------------------

    async def create_all(
        self, models: Optional[Iterable[type[Model]]] = None
    ) -> list[SchemaChange]:
        return await self._schema.create_all(self.models(models))

    async def sync(
        self,
        models: Optional[Iterable[type[Model]]] = None,
        *,
        allow_destructive: bool = False,
    ) -> list[SchemaChange]:
        return await self._schema.sync(
            self.models(models), allow_destructive=allow_destructive
        )

    async def drop_all(
        self,
        models: Optional[Iterable[type[Model]]] = None,
        *,
        if_exists: bool = True,
    ) -> list[SchemaChange]:
        return await self._schema.drop_all(self.models(models), if_exists=if_exists)

    # -- migrations --------------------------------------------------------

    def migrator(self) -> AsyncMigrator:
        return AsyncMigrator(self)

    async def migrate(
        self,
        migrations: Iterable[Migration],
        *,
        target: Optional[str] = None,
    ) -> list[str]:
        return await self.migrator().up(migrations, target=target)

    async def rollback(
        self,
        migrations: Iterable[Migration],
        *,
        steps: int = 1,
    ) -> list[str]:
        return await self.migrator().down(migrations, steps=steps)

    # -- lifecycle ---------------------------------------------------------

    async def close(self) -> None:
        if self._owns:
            if self._pool is not None:
                await self._pool.close()
            if self._client is not None:
                await self._client.close()
        self._client = None
        self._pool = None

    async def __aenter__(self) -> "AsyncDatabase":
        return self

    async def __aexit__(self, *exc_info: Any) -> None:
        await self.close()

    def __repr__(self) -> str:
        if self._client is not None:
            return (
                f"AsyncDatabase(client={self._client.options.host}:"
                f"{self._client.options.port})"
            )
        if self._pool is not None:
            return (
                f"AsyncDatabase(pool={self._pool.options.host}:"
                f"{self._pool.options.port})"
            )
        return "AsyncDatabase(closed)"


def async_connect(
    url: Optional[str] = None,
    *,
    models: Iterable[type[Model]] = (),
    **options: Any,
) -> AsyncDatabase:
    """Create a lazy asynchronous :class:`AsyncDatabase` handle."""
    return AsyncDatabase.connect(url, models=models, **options)


# Unused import check guard when type checking `_ConnectContext`
_ = _ConnectContext

__all__ = [
    "AsyncDatabase",
    "AsyncMigrator",
    "AsyncQuery",
    "AsyncSchemaManager",
    "async_connect",
]
