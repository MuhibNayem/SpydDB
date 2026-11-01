"""Integration tests for the raw driver against a real sonic-server."""

from __future__ import annotations

import concurrent.futures
import datetime as dt
import tempfile
import unittest
from decimal import Decimal as PyDecimal
from pathlib import Path

from sonicdb import (
    Client,
    ConnectionOptions,
    DecimalParam,
    EnumName,
    GeoPoint,
    Pool,
    SonicAuthenticationError,
    SonicConstraintError,
    SonicProtocolError,
    SonicQueryError,
    SonicSchemaError,
    SonicTypeError,
    SonicUnsupportedError,
    Text,
    Vector,
    encode_parameter,
)

try:  # direct module or discovery with tests/ on sys.path
    from .support import Server, server_binary
    from .tls_support import make_tls_material, openssl_available
except ImportError:  # pragma: no cover
    from support import Server, server_binary
    from tls_support import make_tls_material, openssl_available


@unittest.skipUnless(server_binary(), "no sonic-server binary")
class DriverIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.server = Server()
        cls.server.__enter__()
        cls.client = Client(cls.server.options())
        cls.client.execute("drop collection if exists wire_types")
        cls.client.execute(
            "create collection wire_types {"
            " id: u64 primary,"
            " u: u64, i: i64, f32: f32, f64: f64,"
            " dec: decimal(20, 4), s: string(40), txt: text,"
            " bin: bytes, ts: timestamp, d: date, j: json,"
            " vec: vector(3), geo: geo_point,"
            ' en: enum("a", "b"), b: bool'
            " }"
        )

    @classmethod
    def tearDownClass(cls) -> None:
        cls.client.close()
        cls.server.stop()

    def test_token_authentication_and_ping(self) -> None:
        self.client.ping()
        result = self.client.execute("wire_types | where id == 999999 | count")
        self.assertEqual(result.columns[0].name, "count")
        self.assertEqual(result.scalar(), 0)

    def test_all_value_kinds_round_trip(self) -> None:
        insert = (
            "wire_types | insert {"
            " id: $1, u: $2, i: $3, f32: $4, f64: $5,"
            " dec: cast($6 as decimal(20, 4)), s: $7, txt: $8,"
            " bin: $9, ts: $10, d: $11, j: $12,"
            " vec: $13, geo: $14, en: $15, b: $16"
            " }"
        )
        moment = dt.datetime(2024, 5, 6, 7, 8, 9, 123456, tzinfo=dt.timezone.utc)
        parameters = [
            10,
            2**64 - 1,
            -(2**63),
            0.1,
            2.5,
            "12345.6789",
            "héllo",
            Text("long text"),
            b"\x00\xff\x10",
            moment,
            dt.date(2024, 5, 6),
            {"a": [1, 2], "b": None},
            Vector([0.25, 0.5, 0.75]),
            GeoPoint(23.5, 90.5),
            EnumName("b"),
            True,
        ]
        self.client.execute(insert, parameters)
        row = self.client.execute(
            "wire_types | get id=$1 | pick id, u, i, f32, f64, dec, s, txt,"
            " bin, ts, d, j, vec, geo, en, b",
            [10],
        ).one()
        self.assertEqual(row["id"], 10)
        self.assertEqual(row["u"], 2**64 - 1)
        self.assertEqual(row["i"], -(2**63))
        self.assertAlmostEqual(row["f32"], 0.1, places=6)
        self.assertEqual(row["f64"], 2.5)
        self.assertEqual(row["dec"], PyDecimal("12345.6789"))
        self.assertEqual(row["s"], "héllo")
        self.assertEqual(row["txt"], "long text")
        self.assertEqual(row["bin"], b"\x00\xff\x10")
        self.assertEqual(row["ts"], moment)
        self.assertEqual(row["d"], dt.date(2024, 5, 6))
        self.assertEqual(row["j"], {"a": [1, 2], "b": None})
        self.assertEqual(row["vec"], [0.25, 0.5, 0.75])
        self.assertEqual(row["geo"], GeoPoint(23.5, 90.5))
        self.assertEqual(row["en"], "b")
        self.assertIs(row["b"], True)

    def test_result_helpers(self) -> None:
        result = self.client.execute(
            "wire_types | sort id | pick id | take 1"
        )
        self.assertEqual(result.column_names, ["id"])
        self.assertEqual(len(result), 1)
        self.assertEqual(result.first()["id"], 10)
        self.assertEqual(result.one()["id"], 10)
        self.assertEqual(result.scalar(), 10)
        self.assertEqual(
            self.client.execute("wire_types | where id == 999999 | count").scalar(), 0
        )

    def test_errors_are_typed_and_the_connection_survives(self) -> None:
        with self.assertRaises(SonicConstraintError):
            self.client.execute(
                "wire_types | insert { id: $1, s: $2 }", [10, "duplicate"]
            )
        with self.assertRaises(SonicTypeError):
            self.client.execute("wire_types | get id=$1 | set { s: $2 }", [10, 5])
        with self.assertRaises(SonicSchemaError):
            self.client.execute("no_such_collection | count")
        with self.assertRaises(SonicUnsupportedError):
            self.client.execute(
                "wire_types | get id=$1 | set { dec: $2 }",
                [10, PyDecimal("1.25")],
            )
        self.assertGreaterEqual(self.client.execute("wire_types | count").scalar(), 1)
        with self.assertRaises(SonicQueryError):
            self.client.execute("wire_types | count", ["unused", "extra"])

    def test_decimal_as_text_and_cast(self) -> None:
        self.client.execute(
            "wire_types | get id=$1 | set { dec: cast($2 as decimal(20, 4)) }",
            [10, DecimalParam("0.0002", 20, 4).as_text()],
        )
        value = self.client.execute(
            "wire_types | get id=$1 | pick dec", [10]
        ).scalar()
        self.assertEqual(value, PyDecimal("0.0002"))

    def test_scram_authentication(self) -> None:
        scram = Client(self.server.options(scram=True))
        try:
            self.assertEqual(scram.execute("wire_types | count").scalar(), 1)
        finally:
            scram.close()

    def test_a_wrong_scram_password_is_refused(self) -> None:
        options = self.server.options(scram=True)
        options.password = "wrong"
        with self.assertRaises(SonicAuthenticationError):
            Client(options)

    def test_a_wrong_token_is_refused(self) -> None:
        options = self.server.options()
        options.token = "wrong"
        with self.assertRaises(SonicAuthenticationError):
            Client(options)

    @unittest.skipUnless(openssl_available(), "openssl is required for the TLS test")
    def test_tls_authentication(self) -> None:
        with tempfile.TemporaryDirectory(prefix="sonicdb-tls-") as directory:
            material = make_tls_material(Path(directory))
            with Server(
                tls={
                    "certificate": material["certificate"],
                    "private_key": material["private_key"],
                }
            ) as server:
                with Client(server.options(tls=material)) as client:
                    client.execute(
                        "create collection tls_probe { id: u64 primary }"
                    )
                    client.execute("tls_probe | insert { id: 1 }")
                    self.assertEqual(
                        client.execute("tls_probe | count").scalar(), 1
                    )

    def test_pool_reuses_and_discards(self) -> None:
        pool = Pool(self.server.options(), max_idle=2, max_size=2)
        try:
            def count() -> int:
                with pool.checkout() as client:
                    return client.execute("wire_types | count").scalar()

            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as executor:
                values = list(executor.map(lambda _: count(), range(16)))
            self.assertTrue(all(value >= 1 for value in values))
        finally:
            pool.close()


if __name__ == "__main__":
    unittest.main()
