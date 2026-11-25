import { test } from "node:test";
import assert from "node:assert/strict";

import {
  Client,
  Database,
  Decimal,
  DecimalParam,
  EnumName,
  Expression,
  Float32Value,
  GeoPoint,
  IntValue,
  Model,
  NOW,
  SpydProtocolError,
  SpydUnsupportedError,
  SpydValueError,
  TextValue,
  UIntValue,
  VectorValue,
  count,
  crc32c,
  decodeFrame,
  decodeValue,
  encodeFrame,
  encodeValue,
  f,
  parseConnectionString,
  parseType,
  sum,
} from "../src/index.ts";
import { parse, stringify } from "../src/json.ts";

test("CRC-32C matches the check value", () => {
  assert.equal(crc32c(Buffer.from("123456789")), 0xe3069283);
  assert.equal(crc32c(Buffer.alloc(0)), 0);
});

test("a frame round-trips and a changed byte is refused", () => {
  const body = Buffer.from('{"type":"ping"}');
  const frame = encodeFrame(body);
  assert.deepEqual(
    Buffer.from(decodeFrame(frame.subarray(0, 12), frame.subarray(12), 1024)),
    body,
  );
  const damaged = Buffer.from(frame);
  damaged[damaged.length - 1] ^= 1;
  assert.throws(
    () => decodeFrame(damaged.subarray(0, 12), damaged.subarray(12), 1024),
    SpydProtocolError,
  );
});

test("an oversized frame is refused from the header", () => {
  const frame = encodeFrame(Buffer.from("12345"));
  assert.throws(
    () => decodeFrame(frame.subarray(0, 12), frame.subarray(12), 4),
    SpydProtocolError,
  );
});

test("JSON keeps integers above 2^53", () => {
  const text = '{"u":18446744073709551615,"i":-9223372036854775808,"f":1.5}';
  const parsed = parse(text) as { u: bigint; i: bigint; f: number };
  assert.equal(parsed.u, 2n ** 64n - 1n);
  assert.equal(parsed.i, -(2n ** 63n));
  assert.equal(parsed.f, 1.5);
  assert.equal(stringify(parsed), text);
});

test("every value kind encodes and decodes", () => {
  assert.equal(encodeValue(null), "Null");
  assert.deepEqual(encodeValue(true), { Bool: true });
  assert.deepEqual(encodeValue(2n ** 64n - 1n), { U64: 2n ** 64n - 1n });
  assert.deepEqual(encodeValue(-1n), { I64: -1n });
  assert.deepEqual(encodeValue(1.5), { F64: 1.5 });
  assert.deepEqual(encodeValue("ada"), { String: "ada" });
  assert.deepEqual(encodeValue(new TextValue("long")), { Text: "long" });
  assert.deepEqual(encodeValue(new Uint8Array([1, 255])), { Bytes: [1, 255] });
  assert.deepEqual(encodeValue(new Float32Value(0.5)), { F32: 0.5 });
  assert.deepEqual(encodeValue(new UIntValue(7, 16)), { U16: 7n });
  assert.deepEqual(encodeValue(new IntValue(-7, 32)), { I32: -7n });
  assert.deepEqual(encodeValue(new VectorValue([0.25, 0.5])), { Vector: [0.25, 0.5] });
  assert.deepEqual(encodeValue(new GeoPoint(23.5, 90.5)), {
    GeoPoint: { lat: 23.5, lng: 90.5 },
  });
  assert.deepEqual(encodeValue(new EnumName("active")), { String: "active" });
  assert.deepEqual(encodeValue({ a: [1, 2] }), { Json: { a: [1, 2] } });
  const moment = new Date("2024-01-02T03:04:05.006Z");
  assert.deepEqual(encodeValue(moment), { Timestamp: 1704164645006000n });
});

test("decoding keeps big integers, bytes, timestamps and decimals", () => {
  assert.equal(decodeValue({ U64: 2n ** 64n - 1n }), 2n ** 64n - 1n);
  assert.equal(decodeValue({ I64: -(2n ** 63n) }), -(2n ** 63n));
  assert.deepEqual(decodeValue({ Bytes: [1, 2] }), new Uint8Array([1, 2]));
  assert.equal(
    (decodeValue({ Timestamp: 1704164645006000n }) as Date).toISOString(),
    "2024-01-02T03:04:05.006Z",
  );
  assert.equal(
    (decodeValue({ Decimal: { mantissa: 1999n, scale: 2 } }) as Decimal).toString(),
    "19.99",
  );
  assert.equal(decodeValue({ Enum: 1 }), 1);
  assert.throws(() => decodeValue({ Nope: 1 }), SpydProtocolError);
});

test("decimal parsing keeps exact digits", () => {
  assert.equal(new Decimal(1999n, 2).toString(), "19.99");
  assert.equal(Decimal.parse("-0.0002").toString(), "-0.0002");
  assert.equal(Decimal.parse("1.5e2").toString(), "150");
  assert.equal(Decimal.parse("0.005").toFixed(3), "0.005");
  assert.equal(new Decimal(1250n, 2).toFixed(2), "12.50");
});

test("uint and int widths are checked", () => {
  assert.throws(() => encodeValue(new UIntValue(70000, 16)), SpydValueError);
  assert.throws(() => encodeValue(new IntValue(200, 8)), SpydValueError);
  assert.throws(() => encodeValue(2n ** 64n), SpydValueError);
  assert.throws(() => encodeValue(Number.MAX_SAFE_INTEGER + 2), SpydValueError);
});

test("a Decimal parameter is refused without a cast", () => {
  assert.throws(() => encodeValue(new Decimal(1n, 2)), SpydUnsupportedError);
  assert.deepEqual(encodeValue(new DecimalParam("19.99", 10, 2)), {
    String: "19.99",
  });
  assert.equal(
    new DecimalParam("19.99", 10, 2).cast("$1"),
    "cast($1 as decimal(10, 2))",
  );
});

test("the Rust Debug type rendering parses", () => {
  assert.equal(parseType("U64").kind, "U64");
  assert.equal(parseType("String { max_len: Some(160) }").maxLen, 160);
  assert.equal(parseType("String { max_len: None }").maxLen, undefined);
  assert.equal(parseType("Decimal { precision: 10, scale: 2 }").scale, 2);
  assert.equal(parseType("Vector { dimensions: 1536 }").dimensions, 1536);
  assert.deepEqual(parseType('Enum { variants: ["a", "b"] }').variants, ["a", "b"]);
  assert.throws(() => parseType("Decimal { precision: 10 }"), SpydProtocolError);
});

test("connection URLs parse and unknown parameters are refused", () => {
  const options = parseConnectionString(
    "spydwire://db.example:6000?token_env=TOKEN&ca=/ca.pem&server_name=db",
  );
  assert.equal(options.host, "db.example");
  assert.equal(options.port, 6000);
  assert.equal(options.tokenEnv, "TOKEN");
  assert.equal(options.ca, "/ca.pem");
  assert.equal(options.serverName, "db");
  assert.throws(() => parseConnectionString("spydwire://h:1?nope=1"));
  const ipv6 = parseConnectionString(
    "spydwire://[::1]:5433?token=a%2Bb%3Dc&timeout=5",
  );
  assert.equal(ipv6.host, "::1");
  assert.equal(ipv6.port, 5433);
  assert.equal(ipv6.token, "a+b=c");
  assert.equal(ipv6.timeoutMs, 5000);
});

test("a connection needs exactly one credential", async () => {
  await assert.rejects(() =>
    Client.connect({ host: "127.0.0.1", port: 1, token: "t", user: "u" }),
  );
  await assert.rejects(() =>
    Client.connect({ host: "127.0.0.1", port: 1 }),
  );
});

class Widget extends Model {
  static collection = "unit_widgets";
  static fields = {
    id: f.u64({ primary: true, autoIncrement: true }),
    name: f.string(40, { nullable: false }),
    price: f.decimal(12, 2, { default: new Decimal(0n, 2) }),
    active: f.bool({ default: true }),
    note: f.string(20),
  };
  static indexes = [{ name: "by_name", fields: ["name"], unique: true }];
}

test("model DDL and indexes are rendered", () => {
  assert.equal(Widget.col("name").sql, "`name`");
  assert.equal(
    Widget.col("price").gt(Decimal.parse("1.50")).sql,
    "(`price` > ?)",
  );
  const query = Widget.where(Widget.col("price").gt(Decimal.parse("1.50")));
  const [sql, parameters] = query.buildRead();
  assert.match(sql, /cast\(\$1 as decimal\(12, 2\)\)/);
  assert.deepEqual(parameters, ["1.50"]);
  assert.match(sql, /`id`/);
  assert.match(sql, /`note`/);
});

test("order_by emits one comma-separated sort", () => {
  const [sql] = Widget.query().orderBy("-name", "id").buildRead();
  assert.match(sql, /\| sort `name` desc, `id` asc/);
});

test("null comparisons become is null", () => {
  assert.match(Widget.where(Widget.col("note").eq(null)).buildRead()[0], /is null/);
  assert.match(
    Widget.where(Widget.col("note").ne(null)).buildRead()[0],
    /is not null/,
  );
});

test("boolean composition and in-list placeholders", () => {
  const expression = Widget.col("id")
    .gt(1)
    .and(Widget.col("name").inList(["a", "b"]))
    .and(new Expression("not `active`"));
  const [sql, parameters] = Widget.where(expression).limit(5).offset(2).buildRead();
  assert.match(sql, /`id` > \$1/);
  assert.match(sql, /`name` in \[\$2, \$3\]/);
  assert.match(sql, /\| skip 2 \| take 5/);
  assert.deepEqual(encodeValue(parameters[0]), { U64: 1n });
  assert.deepEqual(parameters.slice(1), ["a", "b"]);
});

test("aggregates and group_by render correctly", () => {
  const [sql, parameters] = Widget.query()
    .where(Widget.col("id").gt(1))
    .groupBy("active")
    .aggregate(sum(Widget.col("price")).as("total"), count().as("n"))
    .orderBy("total")
    .limit(3)
    .buildRead();
  assert.match(sql, /\| group by `active`/);
  assert.match(sql, /\| agg sum\(`price`\) as `total`, count\(\*\) as `n`/);
  assert.match(sql, /\| sort `total` asc \| take 3/);
  assert.deepEqual(encodeValue(parameters[0]), { U64: 1n });
});

test("projected queries refuse all()", async () => {
  await assert.rejects(() => Widget.query().select("id").all(), TypeError);
});

test("reserved model names are refused", () => {
  class Broken extends Model {
    static collection = "broken";
    static fields = { id: f.u64({ primary: true }), save: f.string(10) };
  }
  assert.throws(() => Broken.query(), TypeError);
});

test("a model without a primary key gets an implicit _id", () => {
  class Note extends Model {
    static collection = "notes";
    static fields = { body: f.string(20) };
  }
  const names = Note.query().buildRead()[0];
  assert.match(names, /`_id`/);
});

test("database construction validates credentials", () => {
  assert.throws(() => Database.connect({ host: "127.0.0.1", port: 1 }));
});

test("SPD2 binary codec round-trips values and rejects malformed payloads", async () => {
  const {
    MAGIC_V2,
    encodeBinaryRequestFrame,
    decodeBinaryResponse,
    RESP_RESULT,
    VAL_U64,
    VAL_UUID,
    HEADER_BYTES,
  } = await import("../src/binary.ts");
  const reqFrame = encodeBinaryRequestFrame({
    type: "query",
    id: 7,
    sql: "items | where id == $1",
    parameters: [new Decimal(1999n, 2), new TextValue("ada"), new UIntValue(42, 16), new GeoPoint(1.5, 2.5)],
  });
  assert.ok(reqFrame.subarray(0, 4).equals(MAGIC_V2));

  // Verify RESP_RESULT safe vs large u64 conversion matching JSON parity.
  const body = Buffer.concat([
    Buffer.from([RESP_RESULT]),
    Buffer.from([0, 0, 0, 0, 0, 0, 0, 7]),
    Buffer.from([0, 0, 0, 0, 0, 0, 0, 1]),
    Buffer.from([0]),
    Buffer.from([0, 0, 0, 2]),
    Buffer.from([0, 0, 0, 2]), Buffer.from("id"),
    Buffer.from([0, 0, 0, 3]), Buffer.from("U64"),
    Buffer.from([0, 0, 0, 3]), Buffer.from("big"),
    Buffer.from([0, 0, 0, 3]), Buffer.from("U64"),
    Buffer.from([0, 0, 0, 1]),
    Buffer.from([0, 0, 0, 2]),
    Buffer.from([VAL_U64, 0, 0, 0, 0, 0, 0, 0, 5]),
    Buffer.from([VAL_U64, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]),
  ]);
  const decoded = decodeBinaryResponse(body);
  assert.equal(decoded.type, "result");
  const rows = decoded.rows as unknown[][];
  assert.equal(rows[0][0], 5);
  assert.equal(rows[0][1], 2n ** 64n - 1n);

  // Invalid bool byte rejected.
  assert.throws(() => decodeBinaryResponse(Buffer.from([0x85, 0, 0, 0, 0, 0, 0, 0, 1, 0x02])), SpydProtocolError);
  // Trailing bytes rejected.
  assert.throws(() => decodeBinaryResponse(Buffer.from([0x84, 0x99])), SpydProtocolError);
  // Truncated UUID rejected.
  assert.throws(() => decodeBinaryResponse(Buffer.from([VAL_UUID, 1, 2])), SpydProtocolError);
  assert.equal(HEADER_BYTES, 12);
});
