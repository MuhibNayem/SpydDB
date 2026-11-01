import { after, before, describe, test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";

import {
  Client,
  Database,
  Decimal,
  DecimalParam,
  EnumName,
  GeoPoint,
  Migration,
  Model,
  Pool,
  SonicAuthenticationError,
  SonicConstraintError,
  SonicQueryError,
  SonicSchemaError,
  SonicTypeError,
  SonicUnsupportedError,
  TextValue,
  VectorValue,
  count,
  crc32c,
  encodeValue,
  f,
  sum,
} from "../src/index.ts";
import {
  Server,
  opensslAvailable,
  serverBinary,
  tlsMaterial,
} from "./support.ts";

const hasServer = serverBinary() !== null;

if (!hasServer) {
  test("integration tests skipped: no sonic-server binary", { skip: true }, () => {});
} else {
  describe("driver integration", () => {
    let server: Server;
    let client: Client;

    before(async () => {
      server = await new Server().start();
      client = await Client.connect(server.options());
      await client.execute("drop collection if exists ts_wire");
      await client.execute(
        "create collection ts_wire {" +
          " id: u64 primary," +
          " u: u64, i: i64, f32: f32, f64: f64," +
          " dec: decimal(20, 4), s: string(40), txt: text," +
          " bin: bytes, ts: timestamp, d: date, j: json," +
          " vec: vector(3), geo: geo_point," +
          ' en: enum("a", "b"), b: bool }',
      );
    });

    after(async () => {
      await client.close();
      server.stop();
    });

    test("token authentication and ping", async () => {
      await client.ping();
      const result = await client.execute("ts_wire | where id == 999999 | count");
      assert.equal(result.columns[0].name, "count");
      assert.equal(result.scalar(), 0);
    });

    test("all value kinds round-trip", async () => {
      const moment = new Date("2024-05-06T07:08:09.123Z");
      await client.execute(
        "ts_wire | insert { id: $1, u: $2, i: $3, f32: $4, f64: $5," +
          " dec: cast($6 as decimal(20, 4)), s: $7, txt: $8, bin: $9," +
          " ts: $10, d: $11, j: $12, vec: $13, geo: $14, en: $15, b: $16 }",
        [
          10,
          2n ** 64n - 1n,
          -(2n ** 63n),
          0.1,
          2.5,
          new DecimalParam("12345.6789", 20, 4),
          "héllo",
          new TextValue("long text"),
          new Uint8Array([0, 255, 16]),
          moment,
          new Date("2024-05-06T00:00:00.000Z"),
          { a: [1, 2], b: null },
          new VectorValue([0.25, 0.5, 0.75]),
          new GeoPoint(23.5, 90.5),
          new EnumName("b"),
          true,
        ],
      );
      const row = (
        await client.execute(
          "ts_wire | get id=$1 | pick id, u, i, f32, f64, dec, s, txt," +
            " bin, ts, d, j, vec, geo, en, b",
          [10],
        )
      ).one();
      assert.equal(row.id, 10);
      assert.equal(row.u, 2n ** 64n - 1n);
      assert.equal(row.i, -(2n ** 63n));
      assert.ok(Math.abs((row.f32 as number) - 0.1) < 1e-6);
      assert.equal(row.f64, 2.5);
      assert.equal((row.dec as Decimal).toString(), "12345.6789");
      assert.equal(row.s, "héllo");
      assert.equal(row.txt, "long text");
      assert.deepEqual(Array.from(row.bin as Uint8Array), [0, 255, 16]);
      assert.equal((row.ts as Date).toISOString(), moment.toISOString());
      assert.equal((row.d as Date).toISOString(), "2024-05-06T00:00:00.000Z");
      assert.deepEqual(row.j, { a: [1, 2], b: null });
      assert.deepEqual(row.vec, [0.25, 0.5, 0.75]);
      assert.equal((row.geo as GeoPoint).lat, 23.5);
      assert.equal((row.geo as GeoPoint).lng, 90.5);
      assert.equal(row.en, "b");
      assert.equal(row.b, true);
    });

    test("result helpers", async () => {
      const result = await client.execute("ts_wire | sort id | pick id | take 1");
      assert.deepEqual(result.columnNames, ["id"]);
      assert.equal(result.length, 1);
      assert.equal(result.first()!.id, 10);
      assert.equal(result.one().id, 10);
      assert.equal(result.scalar(), 10);
    });

    test("errors are typed and the connection survives", async () => {
      await assert.rejects(
        () =>
          client.execute("ts_wire | insert { id: $1, s: $2 }", [10, "duplicate"]),
        SonicConstraintError,
      );
      await assert.rejects(
        () => client.execute("no_such_collection | count"),
        SonicSchemaError,
      );
      await assert.rejects(
        () => client.execute("ts_wire | get id=$1 | set { s: $2 }", [10, 5]),
        SonicTypeError,
      );
      await assert.rejects(
        () => client.execute("ts_wire | count", ["unused", "extra"]),
        SonicQueryError,
      );
      await assert.rejects(
        () =>
          client.execute("ts_wire | get id=$1 | set { dec: $2 }", [10, new Decimal("1.25")]),
        SonicUnsupportedError,
      );
      assert.ok((await client.execute("ts_wire | count")).scalar() as number >= 1);
    });

    test("decimal as text and cast", async () => {
      await client.execute(
        "ts_wire | get id=$1 | set { dec: cast($2 as decimal(20, 4)) }",
        [10, new DecimalParam("0.0002", 20, 4)],
      );
      const value = (
        await client.execute("ts_wire | get id=$1 | pick dec", [10])
      ).scalar();
      assert.equal((value as Decimal).toString(), "0.0002");
    });

    test("SCRAM authentication", async () => {
      const scram = await Client.connect(server.options({ scram: true }));
      try {
        assert.ok((await scram.execute("ts_wire | count")).scalar() as number >= 1);
      } finally {
        await scram.close();
      }
    });

    test("a wrong SCRAM password is refused", async () => {
      const options = server.options({ scram: true });
      options.password = "wrong";
      await assert.rejects(() => Client.connect(options), SonicAuthenticationError);
    });

    test("a wrong token is refused", async () => {
      const options = server.options();
      options.token = "wrong";
      await assert.rejects(() => Client.connect(options), SonicAuthenticationError);
    });

    test("the pool reuses connections under concurrency", async () => {
      const pool = new Pool(server.options(), { maxIdle: 2, maxSize: 2 });
      try {
        const values = await Promise.all(
          Array.from({ length: 16 }, () =>
            pool.withClient(async (leased) =>
              Number((await leased.execute("ts_wire | count")).scalar()),
            ),
          ),
        );
        assert.ok(values.every((value) => value >= 1));
      } finally {
        await pool.close();
      }
    });

    test("TLS authentication", { skip: !opensslAvailable() }, async () => {
      const directory = mkdtempSync(path.join(tmpdir(), "sonicdb-ts-tls-"));
      try {
        const material = tlsMaterial(directory);
        const secure = await new Server({
          certificate: material.certificate,
          privateKey: material.privateKey,
        }).start();
        try {
          const tlsClient = await Client.connect(
            secure.options({ tls: { ca: material.ca } }),
          );
          try {
            await tlsClient.execute("create collection tls_probe { id: u64 primary }");
            await tlsClient.execute("tls_probe | insert { id: 1 }");
            assert.equal(
              (await tlsClient.execute("tls_probe | count")).scalar(),
              1,
            );
          } finally {
            await tlsClient.close();
          }
        } finally {
          secure.stop();
        }
      } finally {
        rmSync(directory, { recursive: true, force: true });
      }
    });
  });

  describe("ORM integration", () => {
    let server: Server;

    before(async () => {
      server = await new Server().start();
    });

    after(() => {
      server.stop();
    });

    function database(models: Array<typeof Model> = []): Database {
      return Database.connect(server.options(), { models, setDefault: false });
    }

    test("create, get, save, delete", async () => {
      class User extends Model {
        static collection = "ts_orm_users";
        static fields = {
          id: f.u64({ primary: true, autoIncrement: true }),
          email: f.string(120, { unique: true, nullable: false }),
          name: f.string(80, { nullable: false }),
          balance: f.decimal(12, 2, { default: new Decimal(0n, 2) }),
          active: f.bool({ default: true }),
          joined: f.timestamp(),
        };
      }
      const db = database([User]);
      try {
        await db.dropAll([User]);
        await db.createAll([User]);
        const moment = new Date("2024-02-03T04:05:06.000Z");
        const user = await User.create({
          email: "ada@example.test",
          name: "Ada",
          joined: moment,
        });
        assert.ok(user.id);
        assert.equal(user.balance.toString(), "0.00");
        assert.equal(user.active, true);
        assert.equal(await User.count(), 1);
        assert.equal((await User.get({ id: user.id }))!.email, "ada@example.test");
        assert.equal((await User.find(user.id))!.name, "Ada");
        assert.equal((await User.require({ id: user.id })).joined.toISOString(), moment.toISOString());

        user.name = "Grace";
        user.balance = new Decimal("12.50");
        await user.save();
        assert.equal((await User.find(user.id))!.name, "Grace");
        assert.equal((await User.find(user.id))!.balance.toString(), "12.50");
        assert.equal(await user.delete(), 1);
        assert.equal(await User.find(user.id), null);
      } finally {
        await db.close();
      }
    });

    test("bulk create, filtering, and paging", async () => {
      class Item extends Model {
        static collection = "ts_orm_items";
        static fields = {
          id: f.u64({ primary: true, autoIncrement: true }),
          name: f.string(40, { nullable: false }),
          amount: f.i64(),
          active: f.bool({ default: true }),
        };
      }
      const db = database([Item]);
      try {
        await db.dropAll([Item]);
        await db.createAll([Item]);
        const created = await Item.bulkCreate(
          Array.from({ length: 25 }, (_, index) => ({
            name: `item-${String(index).padStart(2, "0")}`,
            amount: index,
          })),
          10,
        );
        assert.equal(created.length, 25);
        assert.equal(await Item.count(), 25);
        assert.equal(await Item.where(Item.col("amount").between(5, 9)).count(), 5);
        assert.equal(await Item.where(Item.col("name").like("item-1%")).count(), 10);
        assert.equal(
          await Item.where(Item.col("amount").inList([1, 2, 3])).count(),
          3,
        );
        assert.equal(
          await Item.where(Item.col("amount").notIn([1, 2, 3])).count(),
          22,
        );
        assert.equal((await Item.query().orderBy("id").first())!.name, "item-00");
        assert.equal(
          (await Item.where(Item.col("name").eq("item-07")).one() as any).amount,
          7,
        );
        assert.equal(await Item.where(Item.col("name").eq("gone")).exists(), false);
        const pages: Item[] = [];
        for await (const item of Item.query().orderBy("id").iterate(10)) {
          pages.push(item);
        }
        assert.deepEqual(
          pages.map((item) => item.amount),
          Array.from({ length: 25 }, (_, index) => index),
        );
        const projected = await Item.query()
          .where(Item.col("amount").lt(2))
          .select("name")
          .rows();
        assert.deepEqual(projected, [{ name: "item-00" }, { name: "item-01" }]);
      } finally {
        await db.close();
      }
    });

    test("updates, deletes, and aggregates", async () => {
      class Account extends Model {
        static collection = "ts_orm_accounts";
        static fields = {
          id: f.u64({ primary: true, autoIncrement: true }),
          owner: f.string(40, { nullable: false }),
          balance: f.decimal(12, 2),
          active: f.bool({ default: true }),
        };
      }
      const db = database([Account]);
      try {
        await db.dropAll([Account]);
        await db.createAll([Account]);
        await Account.bulkCreate([
          { owner: "a", balance: new Decimal("10.00"), active: true },
          { owner: "b", balance: new Decimal("20.00"), active: true },
          { owner: "c", balance: new Decimal("30.00"), active: false },
        ]);
        assert.equal(await Account.count(), 3);
        assert.equal(await Account.where(Account.col("active").eq(true)).count(), 2);
        assert.equal(
          await Account.where(Account.col("balance").gt(new Decimal("15.00"))).count(),
          2,
        );
        const totals = (await Account.query()
          .aggregate(sum(Account.col("balance")).as("total"), count().as("n"))
          .one()) as any;
        assert.equal(totals.total.toString(), "60.00");
        assert.equal(totals.n, 3);
        const grouped = await Account.query()
          .groupBy("active")
          .aggregate(count().as("n"))
          .orderBy("active")
          .rows();
        assert.equal(Number(grouped[0].n) + Number(grouped[1].n), 3);

        assert.equal(
          await Account.where(Account.col("active").eq(true)).update({ active: false }),
          2,
        );
        assert.equal(
          await Account.query().update({
            balance: Account.col("balance").add(new Decimal("1.00")),
          }),
          3,
        );
        const total = (await Account.query()
          .aggregate(sum(Account.col("balance")).as("total"))
          .scalar()) as Decimal;
        assert.equal(total.toString(), "63.00");
        assert.equal(await Account.where(Account.col("owner").eq("a")).delete(), 1);
        assert.equal(await Account.count(), 2);
      } finally {
        await db.close();
      }
    });

    test("upsert and the unique constraint", async () => {
      class Customer extends Model {
        static collection = "ts_orm_customers";
        static fields = {
          id: f.u64({ primary: true, autoIncrement: true }),
          email: f.string(120, { unique: true, nullable: false }),
          name: f.string(80, { nullable: false }),
          balance: f.decimal(12, 2, { default: new Decimal(0n, 2) }),
        };
      }
      const db = database([Customer]);
      try {
        await db.dropAll([Customer]);
        await db.createAll([Customer]);
        const first = await Customer.create({ email: "a@example.test", name: "A" });
        const updated = await Customer.upsert(
          {
            id: first.id,
            email: "a@example.test",
            name: "A2",
            balance: new Decimal("5.00"),
          },
          { on: ["email"] },
        );
        assert.equal(await Customer.count(), 1);
        assert.equal(updated.name, "A2");
        assert.equal(updated.balance.toString(), "5.00");
        await assert.rejects(
          () => Customer.create({ email: "a@example.test", name: "dup" }),
          SonicConstraintError,
        );
        assert.equal(await Customer.count(), 1);
      } finally {
        await db.close();
      }
    });

    test("schema sync adds a field and refuses destructive changes", async () => {
      class PersonV1 extends Model {
        static collection = "ts_orm_people";
        static fields = {
          id: f.u64({ primary: true, autoIncrement: true }),
          name: f.string(60, { nullable: false }),
        };
      }
      class PersonV2 extends Model {
        static collection = "ts_orm_people";
        static fields = {
          id: f.u64({ primary: true, autoIncrement: true }),
          name: f.string(60, { nullable: false }),
          note: f.string(20, { default: "x" }),
        };
      }
      class ValueV1 extends Model {
        static collection = "ts_orm_values";
        static fields = { id: f.u64({ primary: true }), value: f.i32() };
      }
      class ValueV2 extends Model {
        static collection = "ts_orm_values";
        static fields = {
          id: f.u64({ primary: true }),
          value: f.i64(),
          extra: f.string(10, { default: "" }),
        };
      }
      const db = database();
      try {
        await db.dropAll([PersonV1, ValueV1]);
        await db.createAll([PersonV1]);
        await PersonV1.create({ name: "Ada" });
        const changes = await db.sync([PersonV2]);
        assert.ok(changes.some((change) => change.action === "add field"));
        const row = await db.execute("`ts_orm_people` | pick id, name, note");
        assert.equal(row.rows[0][2], "x");
        await PersonV2.create({ name: "Grace" });
        assert.equal(await PersonV2.count(), 2);
        assert.equal((await db.sync([PersonV2])).length, 0);

        await db.createAll([ValueV1]);
        await ValueV1.create({ id: 1, value: 7 });
        await assert.rejects(() => db.sync([ValueV2]), SonicSchemaError);
        await db.sync([ValueV2], { allowDestructive: true });
        const value = await db.execute("`ts_orm_values` | get id=1 | pick value");
        assert.equal(value.rows[0][0], null);
      } finally {
        await db.close();
      }
    });

    test("migrations record checksums and roll back", async () => {
      const migrations = [
        {
          id: "0001_create",
          up: ["create collection ts_orm_migrated { id: u64 primary, name: string(20) }"],
          down: ["drop collection if exists ts_orm_migrated"],
          checksum: "",
        },
        {
          id: "0002_rows",
          up: ['ts_orm_migrated | insert { id: 1, name: "one" }'],
          down: ["ts_orm_migrated | get id=1 | delete"],
          checksum: "",
        },
      ];
      const first = new Migration(migrations[0].id, migrations[0].up, migrations[0].down);
      const second = new Migration(migrations[1].id, migrations[1].up, migrations[1].down);
      const db = database();
      try {
        await db.execute("drop collection if exists ts_orm_migrated");
        await db.execute("drop collection if exists _sonic_orm_migrations");
        assert.deepEqual(await db.migrate([first, second]), ["0001_create", "0002_rows"]);
        assert.equal((await db.migrator().applied())["0001_create"], first.checksum);
        assert.deepEqual(await db.migrate([first, second]), []);
        assert.equal((await db.execute("`ts_orm_migrated` | count")).scalar(), 1);
        const tampered = new Migration(
          "0001_create",
          ["create collection ts_orm_migrated { id: u64 primary }"],
        );
        await assert.rejects(() => db.migrate([tampered]), SonicSchemaError);
        assert.deepEqual(await db.rollback([first, second]), ["0002_rows"]);
        assert.equal((await db.execute("`ts_orm_migrated` | count")).scalar(), 0);
        assert.deepEqual(await db.rollback([first, second]), ["0001_create"]);
        await assert.rejects(() => db.execute("ts_orm_migrated | count"), SonicSchemaError);
      } finally {
        await db.close();
      }
    });

    test("all model field types round-trip", async () => {
      class Everything extends Model {
        static collection = "ts_orm_everything";
        static fields = {
          id: f.u64({ primary: true, autoIncrement: true }),
          flag: f.bool(),
          payload: f.bytes(),
          day: f.date(),
          stamp: f.timestamp(),
          document: f.json(),
          state: f.enumOf(["on", "off"]),
          amount: f.decimal(18, 4),
          embedding: f.vector(3),
          place: f.geoPoint(),
        };
      }
      const db = database([Everything]);
      try {
        await db.dropAll([Everything]);
        await db.createAll([Everything]);
        const moment = new Date("2024-06-07T08:09:10.111Z");
        const row = await Everything.create({
          flag: false,
          payload: new Uint8Array([0, 1, 254]),
          day: new Date("2024-06-07T00:00:00.000Z"),
          stamp: moment,
          document: { list: [1, 2] },
          state: "off",
          amount: new Decimal("1234.5678"),
          embedding: new VectorValue([0.25, 0.5, 0.75]),
          place: new GeoPoint(1.5, 2.5),
        });
        const reloaded = (await Everything.find(row.id))!;
        assert.equal(reloaded.flag, false);
        assert.deepEqual(Array.from(reloaded.payload as Uint8Array), [0, 1, 254]);
        assert.equal((reloaded.day as Date).toISOString(), "2024-06-07T00:00:00.000Z");
        assert.equal((reloaded.stamp as Date).toISOString(), moment.toISOString());
        assert.deepEqual(reloaded.document, { list: [1, 2] });
        assert.equal(reloaded.state, "off");
        assert.equal(reloaded.amount.toString(), "1234.5678");
        assert.deepEqual(reloaded.embedding, [0.25, 0.5, 0.75]);
        assert.equal((reloaded.place as GeoPoint).lat, 1.5);
        assert.equal((reloaded.place as GeoPoint).lng, 2.5);
      } finally {
        await db.close();
      }
    });

    test("transactions are refused over the wire", async () => {
      const db = database();
      try {
        assert.throws(() => db.transaction(), SonicUnsupportedError);
      } finally {
        await db.close();
      }
    });
  });
}
