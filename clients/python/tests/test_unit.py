"""Unit tests that need no server."""

from __future__ import annotations

import datetime as dt
import unittest
from decimal import Decimal as PyDecimal

from spyddb import (
    Client,
    ColumnType,
    DecimalParam,
    EnumName,
    Float32,
    GeoPoint,
    Text,
    UInt,
    Vector,
    SpydProtocolError,
    SpydUnsupportedError,
    SpydValueError,
    crc32c,
    decode_value,
    encode_parameter,
    parse_type,
)
from spyddb.orm import (
    Bool,
    Column,
    Database,
    Decimal,
    Enum,
    Index,
    Int64,
    Model,
    Query,
    String,
    UInt64,
    UInt8,
    count,
    sum,
)
from spyddb.protocol import (
    HEADER_BYTES,
    MAGIC_V2,
    FrameReaderBuffer,
    decode_frame,
    encode_frame,
)


class FrameTests(unittest.TestCase):
    def test_crc32c_check_value(self) -> None:
        self.assertEqual(crc32c(b"123456789"), 0xE3069283)
        self.assertEqual(crc32c(b""), 0x00000000)

    def test_frame_roundtrip_and_corruption(self) -> None:
        body = b'{"type":"ping"}'
        frame = encode_frame(body)
        self.assertEqual(len(frame), HEADER_BYTES + len(body))
        self.assertEqual(
            decode_frame(frame[:HEADER_BYTES], frame[HEADER_BYTES:], 1024), body
        )
        damaged = bytearray(frame)
        damaged[-1] ^= 0x01
        with self.assertRaises(SpydProtocolError):
            decode_frame(bytes(damaged[:HEADER_BYTES]), bytes(damaged[HEADER_BYTES:]), 1024)

    def test_a_frame_above_the_bound_is_refused_from_the_header(self) -> None:
        frame = encode_frame(b"12345")
        with self.assertRaises(SpydProtocolError):
            decode_frame(frame[:HEADER_BYTES], frame[HEADER_BYTES:], 4)

    def test_a_bad_magic_is_refused(self) -> None:
        frame = bytearray(encode_frame(b"ok"))
        frame[0] = ord("X")
        with self.assertRaises(SpydProtocolError):
            decode_frame(bytes(frame[:HEADER_BYTES]), bytes(frame[HEADER_BYTES:]), 1024)


class ValueTests(unittest.TestCase):
    def test_null_is_the_string_null(self) -> None:
        self.assertEqual(encode_parameter(None), "Null")
        self.assertIsNone(decode_value("Null"))

    def test_integers_choose_a_tag_and_respect_the_range(self) -> None:
        self.assertEqual(encode_parameter(2**64 - 1), {"U64": 2**64 - 1})
        self.assertEqual(encode_parameter(-1), {"I64": -1})
        self.assertEqual(decode_value({"U64": 2**64 - 1}), 2**64 - 1)
        with self.assertRaises(SpydValueError):
            encode_parameter(2**64)
        with self.assertRaises(SpydValueError):
            encode_parameter(-(2**63) - 1)

    def test_forced_integer_widths(self) -> None:
        self.assertEqual(encode_parameter(UInt(7, bits=16)), {"U16": 7})
        with self.assertRaises(SpydValueError):
            encode_parameter(UInt(70000, bits=16))

    def test_bytes_are_an_integer_array(self) -> None:
        self.assertEqual(encode_parameter(b"\xde\xad"), {"Bytes": [222, 173]})
        self.assertEqual(decode_value({"Bytes": [222, 173]}), b"\xde\xad")

    def test_timestamp_and_date_are_epoch_units(self) -> None:
        moment = dt.datetime(2024, 1, 2, 3, 4, 5, 6, tzinfo=dt.timezone.utc)
        encoded = encode_parameter(moment)
        self.assertEqual(encoded, {"Timestamp": 1704164645000006})
        self.assertEqual(decode_value(encoded), moment)
        self.assertEqual(encode_parameter(dt.date(1970, 1, 2)), {"Date": 1})
        self.assertEqual(decode_value({"Date": 1}), dt.date(1970, 1, 2))

    def test_decimal_decodes_exactly(self) -> None:
        value = decode_value({"Decimal": {"mantissa": 18446744073709551615, "scale": 2}})
        self.assertEqual(value, PyDecimal("184467440737095516.15"))
        with self.assertRaises(SpydUnsupportedError):
            encode_parameter(PyDecimal("1.25"))

    def test_decimal_parameter_is_text_plus_a_cast(self) -> None:
        parameter = DecimalParam("19.99", 10, 2)
        self.assertEqual(encode_parameter(parameter), {"String": "19.99"})
        self.assertEqual(
            parameter.cast("$1"), "cast($1 as decimal(10, 2))"
        )

    def test_json_vector_geo_and_enum(self) -> None:
        self.assertEqual(
            encode_parameter({"a": [1, 2]}), {"Json": {"a": [1, 2]}}
        )
        self.assertEqual(
            encode_parameter(Vector([0.5, 1.5])), {"Vector": [0.5, 1.5]}
        )
        self.assertEqual(
            encode_parameter(GeoPoint(23.5, 90.5)),
            {"GeoPoint": {"lat": 23.5, "lng": 90.5}},
        )
        self.assertEqual(encode_parameter(EnumName("active")), {"String": "active"})
        self.assertEqual(encode_parameter(Text("x")), {"Text": "x"})
        self.assertEqual(encode_parameter(Float32(1.5)), {"F32": 1.5})

    def test_nan_and_infinity_are_refused(self) -> None:
        with self.assertRaises(SpydValueError):
            encode_parameter(float("nan"))
        with self.assertRaises(SpydValueError):
            encode_parameter(float("inf"))

    def test_unknown_value_tags_are_refused(self) -> None:
        with self.assertRaises(SpydProtocolError):
            decode_value({"Nope": 1})
        with self.assertRaises(SpydProtocolError):
            decode_value(12)


class TypeTests(unittest.TestCase):
    def test_debug_forms_are_parsed(self) -> None:
        cases = {
            "U64": "u64",
            "Bool": "bool",
            "String { max_len: Some(160) }": "string(160)",
            "String { max_len: None }": "string",
            "Decimal { precision: 10, scale: 2 }": "decimal(10, 2)",
            "Vector { dimensions: 1536 }": "vector(1536)",
            'Enum { variants: ["active", "closed"] }': 'enum("active", "closed")',
            "GeoPoint": "geo_point",
            "Timestamp": "timestamp",
        }
        for source, expected in cases.items():
            self.assertEqual(parse_type(source).to_ddl(), expected, source)

    def test_enum_variant_names_are_resolved(self) -> None:
        parsed = parse_type('Enum { variants: ["a", "b"] }')
        self.assertEqual(parsed.enum_variant(1), "b")
        self.assertEqual(parsed.enum_variant(9), 9)

    def test_a_broken_type_is_refused(self) -> None:
        with self.assertRaises(SpydProtocolError):
            parse_type("Decimal { precision: 10 }")
        with self.assertRaises(SpydProtocolError):
            parse_type("String { max_len: Some(1) } trailing")


class ModelTests(unittest.TestCase):
    def test_field_order_and_ddl(self) -> None:
        class Widget(Model):
            __collection__ = "widgets"
            id = UInt64(primary=True, auto_increment=True)
            name = String(40, nullable=False)
            price = Decimal(12, 2, default=PyDecimal("0"))
            tags = Index("by_name", ("name",), unique=True)

        self.assertEqual(Widget._collection, "widgets")
        self.assertEqual(
            [field.name for field in Widget._fields], ["id", "name", "price"]
        )
        ddl = Widget._fields[1].ddl()
        self.assertEqual(ddl, "`name`: string(40) not_null")
        self.assertEqual(
            Widget._fields[2].ddl(), "`price`: decimal(12, 2) default 0"
        )
        self.assertEqual(
            Widget._indexes[0].ddl("widgets"),
            "create unique index `by_name` on `widgets` (`name`)",
        )

    def test_a_model_without_a_primary_key_gets_an_implicit_id(self) -> None:
        class Note(Model):
            __collection__ = "notes"
            body = String(100)

        self.assertEqual(Note._primary_key, ("_id",))
        self.assertTrue(Note._fields[0].auto_increment)

    def test_a_field_colliding_with_a_method_is_refused(self) -> None:
        with self.assertRaises(TypeError):

            class Broken(Model):
                __collection__ = "broken"
                query = String(10)

    def test_an_encrypted_unique_field_uses_a_blind_index(self) -> None:
        class Secret(Model):
            __collection__ = "secrets"
            id = UInt64(primary=True)
            ssn = String(20, encrypted=True, unique=True)

        from spyddb.orm.schema import model_indexes

        indexes = model_indexes(Secret)
        self.assertEqual(len(indexes), 1)
        self.assertTrue(indexes[0].unique)
        self.assertEqual(indexes[0].kind, "blind")

    def test_decimal_expressions_add_a_cast(self) -> None:
        class Money(Model):
            __collection__ = "money"
            id = UInt64(primary=True)
            amount = Decimal(10, 2)

        query = Money.where(Money.amount > PyDecimal("1.50"))
        rendered = repr(query)
        self.assertIn("cast($1 as decimal(10, 2))", rendered)
        self.assertEqual(query._build_read()[1], ["1.50"])

    def test_comparison_with_none_is_a_null_check(self) -> None:
        class Item(Model):
            __collection__ = "items"
            id = UInt64(primary=True)
            note = String(10)

        self.assertIn("is null", repr(Item.where(Item.note == None)))
        self.assertIn("is not null", repr(Item.where(Item.note != None)))

    def test_boolean_and_in_list_rendering(self) -> None:
        class Item(Model):
            __collection__ = "items2"
            id = UInt64(primary=True)
            name = String(10)
            active = Bool()

        expression = (Item.id > 1) & (Item.name.in_(["a", "b"])) & (~Item.active)
        query = Item.where(expression).limit(5).offset(2)
        sql, parameters = query._build_read()
        self.assertIn("`id` > $1", sql)
        self.assertIn("and", sql)
        self.assertIn("`name` in [$2, $3]", sql)
        self.assertIn("not `active`", sql)
        self.assertIn("| skip 2 | take 5", sql)
        self.assertEqual(parameters, [1, "a", "b"])

    def test_order_by_emits_one_sort_clause(self) -> None:
        class Item(Model):
            __collection__ = "items3"
            id = UInt64(primary=True)
            name = String(10)

        query = Item.query().order_by("-name", Item.id)
        sql, _ = query._build_read()
        self.assertIn("| sort `name` desc, `id` asc", sql)

    def test_aggregate_rendering(self) -> None:
        class Item(Model):
            __collection__ = "items4"
            id = UInt64(primary=True)
            amount = Int64()

        sql, parameters = (
            Item.query()
            .where(Item.id > 1)
            .group_by(Item.id)
            .aggregate(sum(Item.amount).as_("total"), count().as_("n"))
            .order_by("total")
            .limit(3)
            ._build_read()
        )
        self.assertIn("| group by `id`", sql)
        self.assertIn("| agg sum(`amount`) as `total`, count(*) as `n`", sql)
        self.assertIn("| sort `total` asc", sql)
        self.assertEqual(parameters, [1])

    def test_projected_queries_refuse_all(self) -> None:
        class Item(Model):
            __collection__ = "items5"
            id = UInt64(primary=True)

        query = Item.query().select(Item.id)
        with self.assertRaises(TypeError):
            query.all()


class URLTests(unittest.TestCase):
    def test_connection_url_parsing(self) -> None:
        from spyddb import ConnectionOptions

        parsed = ConnectionOptions.parse(
            "spydwire://db.example:6000?token_env=TOKEN&ca=/ca.pem&server_name=db"
        )
        self.assertEqual(parsed.host, "db.example")
        self.assertEqual(parsed.port, 6000)
        self.assertEqual(parsed.token_env, "TOKEN")
        self.assertEqual(parsed.ca, "/ca.pem")
        self.assertEqual(parsed.server_name, "db")
        self.assertTrue(parsed.use_tls)

    def test_ipv6_and_percent_encoding(self) -> None:
        from spyddb import ConnectionOptions

        parsed = ConnectionOptions.parse(
            "spydwire://[::1]:5433?token=a%2Bb%3Dc&timeout=5"
        )
        self.assertEqual(parsed.host, "::1")
        self.assertEqual(parsed.port, 5433)
        self.assertEqual(parsed.token, "a+b=c")
        self.assertEqual(parsed.timeout, 5.0)

    def test_unknown_url_parameters_are_refused(self) -> None:
        from spyddb import ConnectionOptions

        with self.assertRaises(ValueError):
            ConnectionOptions.parse("spydwire://h:1?nope=1")

    def test_token_and_user_are_exclusive(self) -> None:
        from spyddb import ConnectionOptions

        with self.assertRaises(ValueError):
            ConnectionOptions(host="h", token="t", user="u").validate()


class SPD2BinaryTests(unittest.TestCase):
    def test_request_and_response_binary_roundtrip_and_safety(self) -> None:
        import struct
        from spyddb.binary import (
            MAGIC_V2,
            RESP_CANCELLED,
            RESP_PONG,
            RESP_RESULT,
            RESP_STATEMENT_PREPARED,
            VAL_ARRAY,
            VAL_BOOL,
            VAL_DECIMAL,
            VAL_NULL,
            VAL_U64,
            BinaryWriter,
            decode_binary_response,
            encode_request_frame,
        )
        from spyddb.protocol import HEADER_BYTES, decode_frame_versioned

        writer = BinaryWriter()
        frame = encode_request_frame(
            writer,
            {
                "type": "query",
                "id": 9,
                "sql": "items | where id == $1",
                "parameters": [2**64 - 1, PyDecimal("-12.34"), GeoPoint(1.5, 2.5)],
            },
        )
        self.assertEqual(bytes(frame[:4]), MAGIC_V2)
        is_v2, checked = decode_frame_versioned(
            frame[:HEADER_BYTES], frame[HEADER_BYTES:], 1024 * 1024
        )
        self.assertTrue(is_v2)
        self.assertEqual(len(checked), len(frame) - HEADER_BYTES)

        # Synthetic RESP_STATEMENT_PREPARED
        prep_body = (
            bytes([RESP_STATEMENT_PREPARED])
            + struct.pack(">QQB", 9, 77, 1)
            + struct.pack(">I", 1)
            + struct.pack(">I", 2)
            + b"id"
            + struct.pack(">I", 3)
            + b"U64"
        )
        decoded_prep = decode_binary_response(prep_body)
        self.assertEqual(decoded_prep["type"], "statement_prepared")
        self.assertEqual(decoded_prep["statement_id"], 77)
        self.assertTrue(decoded_prep["read_only"])

        # Synthetic RESP_RESULT with Decimal and U64::MAX
        res_body = (
            bytes([RESP_RESULT])
            + struct.pack(">QQB", 9, 1, 0)
            + struct.pack(">I", 1)
            + struct.pack(">I", 5)
            + b"price"
            + struct.pack(">I", 29)
            + b"Decimal { precision: 10, s:2}"
            + struct.pack(">I", 1)
            + struct.pack(">I", 2)
            + bytes([VAL_U64])
            + struct.pack(">Q", 2**64 - 1)
            + bytes([VAL_DECIMAL])
            + (-1999).to_bytes(16, "big", signed=True)
            + bytes([2])
        )
        decoded_res = decode_binary_response(res_body)
        self.assertTrue(decoded_res["_binary_decoded"])
        self.assertEqual(decoded_res["rows"][0][0], 2**64 - 1)
        self.assertEqual(decoded_res["rows"][0][1], PyDecimal("-19.99"))

        # Safety checks: bad bool, trailing bytes, scale > 38, oversized count
        with self.assertRaises(SpydProtocolError):
            decode_binary_response(bytes([RESP_CANCELLED]) + struct.pack(">QB", 1, 2))
        with self.assertRaises(SpydProtocolError):
            decode_binary_response(bytes([RESP_PONG, 0xFF]))
        with self.assertRaises(SpydProtocolError):
            decode_binary_response(
                bytes([RESP_RESULT])
                + struct.pack(">QQB", 1, 0, 0)
                + struct.pack(">I", 1)
                + struct.pack(">I", 1)
                + b"x"
                + struct.pack(">I", 3)
                + b"I64"
                + struct.pack(">I", 1)
                + struct.pack(">I", 1)
                + bytes([VAL_DECIMAL])
                + (1).to_bytes(16, "big", signed=True)
                + bytes([39])
            )
        # Depth > 32 rejected
        deep = bytearray(
            bytes([RESP_RESULT])
            + struct.pack(">QQB", 1, 0, 0)
            + struct.pack(">I", 1)
            + struct.pack(">I", 1)
            + b"x"
            + struct.pack(">I", 3)
            + b"I64"
            + struct.pack(">I", 1)
            + struct.pack(">I", 1)
        )
        for _ in range(34):
            deep.extend(bytes([VAL_ARRAY]) + struct.pack(">I", 1))
        deep.append(VAL_NULL)
        with self.assertRaises(SpydProtocolError):
            decode_binary_response(bytes(deep))
        # Boolean VAL_BOOL invalid byte inside RESP_RESULT
        with self.assertRaises(SpydProtocolError):
            decode_binary_response(
                bytes([RESP_RESULT])
                + struct.pack(">QQB", 1, 0, 0)
                + struct.pack(">I", 1)
                + struct.pack(">I", 1)
                + b"b"
                + struct.pack(">I", 4)
                + b"Bool"
                + struct.pack(">I", 1)
                + struct.pack(">I", 1)
                + bytes([VAL_BOOL, 9])
            )

    def test_frame_reader_buffer_clears_and_compacts_without_buffer_error(self) -> None:
        import struct
        from spyddb.binary import RESP_PONG, decode_binary_response

        body = bytes([RESP_PONG])
        frame = MAGIC_V2 + struct.pack(">II", len(body), crc32c(body)) + body
        chunks = [frame[:5], frame[5:] + frame[:4], frame[4:]]

        class FakeSocket:
            def recv(self, _n: int) -> bytes:
                return chunks.pop(0) if chunks else b""

        reader = FrameReaderBuffer()
        sock = FakeSocket()
        is_bin1, body1 = reader.read_frame_versioned(sock)
        self.assertTrue(is_bin1)
        self.assertEqual(decode_binary_response(body1)["type"], "pong")
        is_bin2, body2 = reader.read_frame_versioned(sock)
        self.assertTrue(is_bin2)
        self.assertEqual(decode_binary_response(body2)["type"], "pong")


if __name__ == "__main__":
    unittest.main()
