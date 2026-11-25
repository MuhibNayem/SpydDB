"""Live TLS integration tests for Python AsyncClient, AsyncPool, and AsyncDatabase ORM.

Skips cleanly when SPYDDB_ADDRESS is unset so offline test runs pass.
"""

from __future__ import annotations

import asyncio
import os
import unittest
from decimal import Decimal as PyDecimal
from typing import Optional

from spyddb import AsyncPool, Client, SpydSchemaError
from spyddb.orm import (
    AsyncDatabase,
    Bool,
    Decimal,
    Migration,
    Model,
    String,
    UInt64,
    count,
    sum,
)
from spyddb.orm.fields import quote_identifier
from spyddb.orm.schema import MIGRATIONS_COLLECTION, SCHEMA_COLLECTION


def _live_dsn() -> Optional[str]:
    address = os.environ.get("SPYDDB_ADDRESS")
    if not address:
        return None
    token = os.environ.get("SPYDDB_TOKEN", "")
    params = [f"token={token}"]
    if os.environ.get("SPYDDB_TLS"):
        params.append(f"tls={os.environ['SPYDDB_TLS']}")
    if os.environ.get("SPYDDB_CA"):
        params.append(f"ca={os.environ['SPYDDB_CA']}")
    if os.environ.get("SPYDDB_SERVER_NAME"):
        params.append(f"server_name={os.environ['SPYDDB_SERVER_NAME']}")
    return f"spydwire://{address}?{'&'.join(params)}"


class PyAsyncUser(Model):
    __collection__ = "py_async_orm_users"
    id = UInt64(primary=True, auto_increment=True)
    email = String(160, unique=True, nullable=False)
    name = String(80, nullable=False)
    balance = Decimal(12, 2, default=PyDecimal("0.00"))
    active = Bool(default=True)


class AsyncLiveTests(unittest.IsolatedAsyncioTestCase):
    async def test_async_pool_orm_transactions_prepared_and_migrations_over_tls(self) -> None:
        dsn = _live_dsn()
        if not dsn:
            self.skipTest("SPYDDB_ADDRESS is not set")

        cleanup_cols = (
            "py_async_raw",
            "py_async_orm_users",
            "py_async_mig_notes",
            SCHEMA_COLLECTION,
            MIGRATIONS_COLLECTION,
        )

        def drop_all_sync() -> None:
            with Client.connect(dsn) as admin:
                for col in cleanup_cols:
                    admin.execute(f"drop collection if exists {quote_identifier(col)}")

        drop_all_sync()
        try:
            # 1. Raw AsyncPool concurrency over TLS SPD2
            async with AsyncPool(dsn, max_idle=8, max_size=8) as raw_pool:
                await raw_pool.ping()
                await raw_pool.execute(
                    "create collection py_async_raw { id: u64 primary }"
                )
                await raw_pool.execute(
                    "py_async_raw | insert [{ id: 1 }, { id: 2 }, { id: 3 }, { id: 4 }, { id: 5 }, { id: 6 }, { id: 7 }, { id: 8 }]"
                )
                results = await asyncio.gather(
                    *[
                        raw_pool.execute(
                            "py_async_raw | where id == $1 | pick id", [i]
                        )
                        for i in range(1, 9)
                    ]
                )
                self.assertEqual([r.scalar() for r in results], list(range(1, 9)))

            # 2. AsyncDatabase ORM schema, CRUD, concurrent queries, aggregates, iterate
            class PyAsyncUserV1(Model):
                __collection__ = "py_async_orm_users"
                id = UInt64(primary=True, auto_increment=True)
                email = String(160, unique=True, nullable=False)
                name = String(80, nullable=False)
                balance = Decimal(12, 2, default=PyDecimal("0.00"))
                active = Bool(default=True)

            class PyAsyncUserV2(Model):
                __collection__ = "py_async_orm_users"
                id = UInt64(primary=True, auto_increment=True)
                email = String(160, unique=True, nullable=False)
                name = String(80, nullable=False)
                balance = Decimal(12, 2, default=PyDecimal("0.00"))
                active = Bool(default=True)
                tier = String(40, default="free")

            async with AsyncDatabase.connect(dsn, max_idle=8, pool_size=8) as db:
                await db.ping()
                await db.create_all([PyAsyncUserV1])
                await db.create_all([PyAsyncUserV1])

                ada = await db.create(
                    PyAsyncUserV1,
                    email="ada-py@example.test",
                    name="Ada",
                    balance=PyDecimal("12.50"),
                    active=True,
                )
                grace = await db.create(
                    PyAsyncUserV1,
                    email="grace-py@example.test",
                    name="Grace",
                    balance=PyDecimal("25.00"),
                    active=True,
                )
                self.assertIsNotNone(ada.id)
                self.assertIsNotNone(grace.id)

                # Parallel ORM queries
                async def check_task() -> None:
                    got = await db.require(PyAsyncUserV1, id=ada.id)
                    self.assertEqual(got.email, "ada-py@example.test")
                    n = await db.query(PyAsyncUserV1).where(PyAsyncUserV1.active == True).count()
                    self.assertEqual(n, 2)

                await asyncio.gather(*[check_task() for _ in range(6)])

                agg_rows = (
                    await db.query(PyAsyncUserV1)
                    .group_by(PyAsyncUserV1.active)
                    .aggregate(count().as_("n"), sum(PyAsyncUserV1.balance).as_("total"))
                    .rows()
                )
                self.assertEqual(agg_rows[0]["n"], 2)

                # PreparedStatement + additive sync DDL auto-reprepare
                stmt = await db.prepare(
                    "py_async_orm_users | where `email` == $1 | pick id, email, name, balance, active"
                )
                changes = await db.sync([PyAsyncUserV2])
                self.assertTrue(changes)
                prep_res = await db.execute_prepared(stmt, ["ada-py@example.test"])
                self.assertEqual(prep_res.first()["name"], "Ada")
                self.assertTrue(await db.close_prepared(stmt))

                ada.balance = PyDecimal("30.00")
                await db.save(ada)
                refreshed = await db.require(PyAsyncUserV2, id=ada.id)
                self.assertEqual(refreshed.balance, PyDecimal("30.00"))
                self.assertEqual(refreshed.tier, "free")

                # Iterate + Upsert + Transaction rollback & commit
                iterated = [u.name async for u in db.query(PyAsyncUserV2).iterate(batch_size=1)]
                self.assertEqual(len(iterated), 2)

                upserted = await db.upsert(
                    PyAsyncUserV2,
                    {
                        "email": "ada-py@example.test",
                        "name": "Ada Lovelace",
                        "balance": PyDecimal("45.00"),
                        "active": True,
                        "tier": "pro",
                    },
                    on=["email"],
                )
                self.assertEqual(upserted.name, "Ada Lovelace")

                with self.assertRaises(RuntimeError):
                    async with db.transaction():
                        await db.create(
                            PyAsyncUserV2,
                            email="rolledback-py@example.test",
                            name="RolledBack",
                            balance=PyDecimal("1.00"),
                            active=False,
                        )
                        raise RuntimeError("abort async tx")
                self.assertIsNone(
                    await db.query(PyAsyncUserV2)
                    .where(PyAsyncUserV2.email == "rolledback-py@example.test")
                    .first()
                )

                async with db.transaction():
                    committed = await db.create(
                        PyAsyncUserV2,
                        email="committed-py@example.test",
                        name="Committed",
                        balance=PyDecimal("9.99"),
                        active=True,
                        tier="team",
                    )
                self.assertEqual(await db.query(PyAsyncUserV2).count(), 3)
                self.assertEqual(await db.delete(committed), 1)

                # Migrations
                migs = [
                    Migration(
                        "0001_py_async_notes",
                        ["create collection py_async_mig_notes { id: u64 primary, body: text }"],
                        ["drop collection if exists py_async_mig_notes"],
                    )
                ]
                self.assertEqual(await db.migrate(migs), ["0001_py_async_notes"])
                tampered = [
                    Migration(
                        "0001_py_async_notes",
                        ["create collection py_async_mig_notes { id: u64 primary, body: string(20) }"],
                        ["drop collection if exists py_async_mig_notes"],
                    )
                ]
                with self.assertRaises(SpydSchemaError):
                    await db.migrate(tampered)
                self.assertEqual(
                    await db.rollback(migs, steps=1), ["0001_py_async_notes"]
                )
        finally:
            drop_all_sync()
