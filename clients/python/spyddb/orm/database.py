"""The ORM facade: one database, its models, schema, and migrations."""

from __future__ import annotations

import contextvars
from contextlib import contextmanager
from dataclasses import replace
from typing import Any, Iterable, Iterator, Optional

from ..client import Client, ConnectionOptions, Pool, Result
from ..errors import SpydUnsupportedError
from .migrations import Migration, Migrator
from .model import Model, registered_models, set_default_database
from .schema import SchemaChange, SchemaManager


class Database:
    """A SpydDB database for models.

    Pass a :class:`~spyddb.client.Client` to share an existing connection, a
    :class:`~spyddb.client.Pool` for an existing pool, or a connection string
    and the database owns a lazy pool.  Models are bound to the database, so
    one model class serves one database at a time.
    """

    def __init__(
        self,
        target: Client | Pool | ConnectionOptions | str | None = None,
        *,
        models: Iterable[type[Model]] = (),
        set_default: bool = True,
        max_idle: int = 8,
        pool_size: Optional[int] = None,
        **options: Any,
    ) -> None:
        self._client: Optional[Client] = None
        self._pool: Optional[Pool] = None
        self._owns = False
        self._tx_client: contextvars.ContextVar[Optional[Client]] = (
            contextvars.ContextVar(f"spyddb_tx_{id(self)}", default=None)
        )
        if isinstance(target, Client):
            self._client = target
        elif isinstance(target, Pool):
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
                raise TypeError("a database needs a client, pool, URL, or options")
            self._pool = Pool(
                parsed, max_idle=max_idle, max_size=pool_size
            )
            self._owns = True
        self._schema = SchemaManager(self)
        self._models = list(models)
        for model in self._models:
            model.bind(self)
        if set_default:
            set_default_database(self)

    @classmethod
    def connect(
        cls,
        url: Optional[str] = None,
        *,
        models: Iterable[type[Model]] = (),
        **options: Any,
    ) -> "Database":
        """Open a database from ``spydwire://...`` or keyword options."""
        return cls(url, models=models, **options)

    # -- connections -------------------------------------------------------

    @contextmanager
    def connection(self) -> Iterator[Client]:
        tx_client = self._tx_client.get()
        if tx_client is not None:
            yield tx_client
            return
        if self._client is not None:
            yield self._client
            return
        assert self._pool is not None
        with self._pool.checkout() as client:
            yield client

    def execute(self, sql: str, parameters: Optional[list[Any]] = None) -> Result:
        with self.connection() as client:
            return client.execute(sql, parameters or [])

    query = execute

    def ping(self) -> None:
        with self.connection() as client:
            client.ping()

    # -- models ------------------------------------------------------------

    def register(self, *models: type[Model]) -> "Database":
        for model in models:
            model.bind(self)
            if model not in self._models:
                self._models.append(model)
        return self

    def models(self, models: Optional[Iterable[type[Model]]] = None) -> list[type[Model]]:
        if models is not None:
            return list(models)
        if self._models:
            return list(self._models)
        return [
            model
            for model in registered_models().values()
            if not getattr(model, "_abstract", False)
        ]

    # -- schema ------------------------------------------------------------

    def create_all(
        self, models: Optional[Iterable[type[Model]]] = None
    ) -> list[SchemaChange]:
        return self._schema.create_all(self.models(models))

    def sync(
        self,
        models: Optional[Iterable[type[Model]]] = None,
        *,
        allow_destructive: bool = False,
    ) -> list[SchemaChange]:
        return self._schema.sync(
            self.models(models), allow_destructive=allow_destructive
        )

    def drop_all(
        self,
        models: Optional[Iterable[type[Model]]] = None,
        *,
        if_exists: bool = True,
    ) -> list[SchemaChange]:
        return self._schema.drop_all(self.models(models), if_exists=if_exists)

    # -- migrations --------------------------------------------------------

    def migrator(self) -> Migrator:
        return Migrator(self)

    def migrate(
        self,
        migrations: Iterable[Migration],
        *,
        target: Optional[str] = None,
    ) -> list[str]:
        return self.migrator().up(migrations, target=target)

    def rollback(
        self,
        migrations: Iterable[Migration],
        *,
        steps: int = 1,
    ) -> list[str]:
        return self.migrator().down(migrations, steps=steps)

    # -- transactions ------------------------------------------------------

    @contextmanager
    def transaction(self) -> Iterator["Database"]:
        if self._tx_client.get() is not None:
            raise SpydUnsupportedError("nested transactions are not supported")
        with self.connection() as client:
            client.begin()
            token = self._tx_client.set(client)
            try:
                yield self
            except BaseException:
                try:
                    client.rollback()
                except Exception:
                    client.close()
                raise
            else:
                client.commit()
            finally:
                self._tx_client.reset(token)

    # -- lifecycle ---------------------------------------------------------

    def close(self) -> None:
        if self._owns:
            if self._pool is not None:
                self._pool.close()
            if self._client is not None:
                self._client.close()
        self._client = None
        self._pool = None

    def __enter__(self) -> "Database":
        return self

    def __exit__(self, *exc_info: Any) -> None:
        self.close()

    def __repr__(self) -> str:
        if self._client is not None:
            return f"Database(client={self._client.options.host}:"\
                   f"{self._client.options.port})"
        if self._pool is not None:
            return f"Database(pool={self._pool.options.host}:"\
                   f"{self._pool.options.port})"
        return "Database(closed)"


def connect(
    url: Optional[str] = None,
    *,
    models: Iterable[type[Model]] = (),
    **options: Any,
) -> Database:
    return Database.connect(url, models=models, **options)


__all__ = ["Database", "connect"]
