"""Integration tests for the ORM against a real spyd-server."""

from __future__ import annotations

import datetime as dt
import unittest
from decimal import Decimal as PyDecimal

from spyddb import ConnectionOptions, SpydConstraintError, SpydSchemaError, SpydUnsupportedError
from spyddb.orm import (
    Bool,
    Bytes,
    Database,
    Date,
    Decimal,
    Enum,
    GeoPoint,
    GeoPointValue,
    Int32,
    Int64,
    Json,
    Migration,
    Model,
    String,
    Timestamp,
    UInt64,
    Vector,
    count,
    sum,
)

try:  # direct module or discovery with tests/ on sys.path
    from .support import Server, server_binary
except ImportError:  # pragma: no cover
    from support import Server, server_binary


@unittest.skipUnless(server_binary(), "no spyd-server binary")
class OrmIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.server = Server()
        cls.server.__enter__()
        cls.database = Database(cls.server.options(), set_default=False)

    @classmethod
    def tearDownClass(cls) -> None:
        cls.database.close()
        cls.server.stop()

    def test_create_get_save_delete(self) -> None:
        class User(Model):
            __collection__ = "orm_crud_users"
            id = UInt64(primary=True, auto_increment=True)
            email = String(120, unique=True, nullable=False)
            name = String(80, nullable=False)
            balance = Decimal(12, 2, default=PyDecimal("0"))
            active = Bool(default=True)
            joined = Timestamp()

        db = self.database
        db.drop_all([User])
        db.create_all([User])
        moment = dt.datetime(2024, 2, 3, 4, 5, 6, tzinfo=dt.timezone.utc)
        user = User.create(
            email="ada@example.test", name="Ada", joined=moment
        )
        self.assertIsNotNone(user.id)
        self.assertEqual(user.balance, PyDecimal("0"))
        self.assertIs(user.active, True)
        self.assertEqual(User.count(), 1)
        self.assertEqual(User.get(id=user.id).email, "ada@example.test")
        self.assertEqual(User.find(user.id).name, "Ada")
        self.assertEqual(User.require(id=user.id).joined, moment)
        self.assertIsNone(User.get(id=999999))

        user.name = "Grace"
        user.balance = PyDecimal("12.50")
        user.save()
        reloaded = User.find(user.id)
        self.assertEqual(reloaded.name, "Grace")
        self.assertEqual(reloaded.balance, PyDecimal("12.50"))

        self.assertEqual(user.delete(), 1)
        self.assertIsNone(User.find(user.id))
        self.assertEqual(User.count(), 0)

    def test_bulk_create_and_paging(self) -> None:
        class Item(Model):
            __collection__ = "orm_bulk_items"
            id = UInt64(primary=True, auto_increment=True)
            name = String(40, nullable=False)
            amount = Int64()
            active = Bool(default=True)

        db = self.database
        db.drop_all([Item])
        db.create_all([Item])
        rows = [
            {"name": f"item-{index:02d}", "amount": index}
            for index in range(25)
        ]
        created = Item.bulk_create(rows, chunk_size=10)
        self.assertEqual(len(created), 25)
        self.assertEqual(Item.count(), 25)
        self.assertEqual(Item.where(Item.active == True).count(), 25)
        self.assertEqual(Item.where(Item.amount.between(5, 9)).count(), 5)
        self.assertEqual(Item.where(Item.name.like("item-1%")).count(), 10)
        self.assertEqual(Item.where(Item.amount.in_([1, 2, 3])).count(), 3)
        self.assertEqual(Item.where(Item.amount.not_in([1, 2, 3])).count(), 22)
        self.assertEqual(Item.where(Item.name.is_not_null()).count(), 25)

        first = Item.query().order_by(Item.id).first()
        self.assertEqual(first.name, "item-00")
        one = Item.where(Item.name == "item-07").one()
        self.assertEqual(one.amount, 7)
        self.assertTrue(Item.where(Item.name == "item-07").exists())
        self.assertFalse(Item.where(Item.name == "missing").exists())

        pages = list(Item.query().order_by(Item.id).iterate(batch_size=10))
        self.assertEqual([item.amount for item in pages], list(range(25)))

        projected = Item.query().where(Item.amount < 2).select(Item.name).rows()
        self.assertEqual(projected, [{"name": "item-00"}, {"name": "item-01"}])

    def test_query_update_delete_and_aggregates(self) -> None:
        class Account(Model):
            __collection__ = "orm_agg_accounts"
            id = UInt64(primary=True, auto_increment=True)
            owner = String(40, nullable=False)
            balance = Decimal(12, 2)
            active = Bool(default=True)

        db = self.database
        db.drop_all([Account])
        db.create_all([Account])
        Account.bulk_create(
            [
                {"owner": "a", "balance": PyDecimal("10.00"), "active": True},
                {"owner": "b", "balance": PyDecimal("20.00"), "active": True},
                {"owner": "c", "balance": PyDecimal("30.00"), "active": False},
            ]
        )
        self.assertEqual(Account.count(), 3)
        self.assertEqual(Account.where(Account.active == True).count(), 2)
        self.assertEqual(
            Account.where(Account.balance > PyDecimal("15.00")).count(), 2
        )
        self.assertEqual(
            Account.query()
            .where(Account.owner.in_(["a", "c"]))
            .order_by(Account.balance.desc())
            .first()
            .owner,
            "c",
        )
        totals = Account.query().aggregate(
            sum(Account.balance).as_("total"), count().as_("n")
        ).one()
        self.assertEqual(totals["total"], PyDecimal("60.00"))
        self.assertEqual(totals["n"], 3)
        grouped = (
            Account.query()
            .group_by(Account.active)
            .aggregate(count().as_("n"))
            .order_by("active")
            .rows()
        )
        self.assertEqual(grouped[0]["n"] + grouped[1]["n"], 3)

        changed = Account.where(Account.active == True).update(active=False)
        self.assertEqual(changed, 2)
        self.assertEqual(Account.where(Account.active == False).count(), 3)
        changed = Account.query().update(
            balance=Account.balance + PyDecimal("1.00")
        )
        self.assertEqual(changed, 3)
        self.assertEqual(
            Account.query().aggregate(sum(Account.balance).as_("total")).scalar(),
            PyDecimal("63.00"),
        )
        deleted = Account.where(Account.owner == "a").delete()
        self.assertEqual(deleted, 1)
        self.assertEqual(Account.count(), 2)

    def test_upsert_and_unique_violation(self) -> None:
        class Customer(Model):
            __collection__ = "orm_upsert_customers"
            id = UInt64(primary=True, auto_increment=True)
            email = String(120, unique=True, nullable=False)
            name = String(80, nullable=False)
            balance = Decimal(12, 2, default=PyDecimal("0"))

        db = self.database
        db.drop_all([Customer])
        db.create_all([Customer])
        first = Customer.create(email="a@example.test", name="A")
        updated = Customer.upsert(
            {
                "id": first.id,
                "email": "a@example.test",
                "name": "A2",
                "balance": PyDecimal("5.00"),
            },
            on=["email"],
        )
        self.assertEqual(Customer.count(), 1)
        self.assertEqual(updated.name, "A2")
        self.assertEqual(updated.balance, PyDecimal("5.00"))
        with self.assertRaises(SpydConstraintError):
            Customer.create(email="a@example.test", name="duplicate")
        self.assertEqual(Customer.count(), 1)

    def test_schema_sync_adds_a_field(self) -> None:
        class PersonV1(Model):
            __collection__ = "orm_sync_people"
            id = UInt64(primary=True, auto_increment=True)
            name = String(60, nullable=False)

        class PersonV2(Model):
            __collection__ = "orm_sync_people"
            id = UInt64(primary=True, auto_increment=True)
            name = String(60, nullable=False)
            note = String(20, default="x")

        db = self.database
        db.drop_all([PersonV1])
        db.create_all([PersonV1])
        PersonV1.create(name="Ada")
        changes = db.sync([PersonV2])
        actions = [change.action for change in changes]
        self.assertIn("add field", actions)
        rows = db.execute(
            "`orm_sync_people` | pick id, name, note"
        ).rows
        self.assertEqual(rows[0][2], "x")
        PersonV2.create(name="Grace")
        self.assertEqual(PersonV2.count(), 2)
        self.assertEqual(db.sync([PersonV2]), [])

    def test_schema_sync_refuses_destructive_changes(self) -> None:
        class ValueV1(Model):
            __collection__ = "orm_sync_values"
            id = UInt64(primary=True)
            value = Int32()

        class ValueV2(Model):
            __collection__ = "orm_sync_values"
            id = UInt64(primary=True)
            value = Int64()
            extra = String(10, default="")

        db = self.database
        db.drop_all([ValueV1])
        db.create_all([ValueV1])
        ValueV1.create(id=1, value=7)
        with self.assertRaises(SpydSchemaError):
            db.sync([ValueV2])
        db.sync([ValueV2], allow_destructive=True)
        row = db.execute("`orm_sync_values` | get id=1 | pick id, value").rows[0]
        self.assertEqual(row[0], 1)
        self.assertIsNone(row[1])

    def test_migrations_record_checksums_and_roll_back(self) -> None:
        migrations = [
            Migration(
                "0001_create",
                [
                    "create collection orm_migrated {"
                    " id: u64 primary, name: string(20) }"
                ],
                ["drop collection if exists orm_migrated"],
            ),
            Migration(
                "0002_rows",
                [
                    'orm_migrated | insert { id: 1, name: "one" }',
                ],
                ["orm_migrated | get id=1 | delete"],
            ),
        ]
        db = self.database
        db.execute("drop collection if exists orm_migrated")
        db.execute("drop collection if exists _spyd_orm_migrations")
        self.assertEqual(db.migrate(migrations), ["0001_create", "0002_rows"])
        self.assertEqual(db.migrator().applied()["0001_create"], migrations[0].checksum)
        self.assertEqual(db.migrate(migrations), [])
        self.assertEqual(
            db.execute("`orm_migrated` | count").scalar(), 1
        )
        tampered = Migration(
            "0001_create",
            ["create collection orm_migrated { id: u64 primary }"],
        )
        with self.assertRaises(SpydSchemaError):
            db.migrate([tampered])
        self.assertEqual(db.rollback(migrations, steps=1), ["0002_rows"])
        self.assertEqual(db.execute("`orm_migrated` | count").scalar(), 0)
        self.assertEqual(db.rollback(migrations, steps=1), ["0001_create"])
        with self.assertRaises(SpydSchemaError):
            db.execute("orm_migrated | count")

    def test_explain_and_transactions(self) -> None:
        class Simple(Model):
            __collection__ = "orm_simple"
            id = UInt64(primary=True)
            name = String(20)

        db = self.database
        db.drop_all([Simple])
        db.create_all([Simple])
        Simple.create(id=1, name="a")
        plan = Simple.where(Simple.id == 1).explain()
        self.assertTrue(plan)
        self.assertIn("scan", " ".join(plan).lower())

        with self.assertRaises(RuntimeError):
            with db.transaction():
                Simple.create(id=2, name="rolled_back")
                raise RuntimeError("abort tx")
        self.assertIsNone(Simple.get(id=2))

        with db.transaction():
            Simple.create(id=3, name="committed")
        self.assertEqual(Simple.require(id=3).name, "committed")

    def test_types_round_trip_through_a_model(self) -> None:
        class Everything(Model):
            __collection__ = "orm_everything"
            id = UInt64(primary=True, auto_increment=True)
            flag = Bool()
            payload = Bytes()
            day = Date()
            stamp = Timestamp()
            document = Json()
            state = Enum("on", "off")
            amount = Decimal(18, 4)
            embedding = Vector(3)
            place = GeoPoint()

        db = self.database
        db.drop_all([Everything])
        db.create_all([Everything])
        moment = dt.datetime(2024, 6, 7, 8, 9, 10, 111213, tzinfo=dt.timezone.utc)
        row = Everything.create(
            flag=False,
            payload=b"\x00\x01\xfe",
            day=dt.date(2024, 6, 7),
            stamp=moment,
            document={"list": [1, 2]},
            state="off",
            amount=PyDecimal("1234.5678"),
            embedding=[0.25, 0.5, 0.75],
            place=GeoPointValue(1.5, 2.5),
        )
        reloaded = Everything.find(row.id)
        self.assertIs(reloaded.flag, False)
        self.assertEqual(reloaded.payload, b"\x00\x01\xfe")
        self.assertEqual(reloaded.day, dt.date(2024, 6, 7))
        self.assertEqual(reloaded.stamp, moment)
        self.assertEqual(reloaded.document, {"list": [1, 2]})
        self.assertEqual(reloaded.state, "off")
        self.assertEqual(reloaded.amount, PyDecimal("1234.5678"))
        self.assertEqual(reloaded.embedding, [0.25, 0.5, 0.75])
        self.assertEqual(reloaded.place, GeoPointValue(1.5, 2.5))


if __name__ == "__main__":
    unittest.main()
