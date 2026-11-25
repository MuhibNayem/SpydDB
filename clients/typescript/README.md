# spyddb

The official TypeScript/JavaScript driver and ORM for SpydDB, speaking
**SpydWire v2 (`SPD2` canonical binary fast path)** with transparent `SPD1` JSON
compatibility, `TCP_NODELAY`, coalesced frame writes, 64 KiB read buffering,
prepared statements (`prepare()` / `executePrepared()` / `closePrepared()` with
automatic re-prepare on DDL schema changes), database selection
(`useDatabase()`), interactive transactions (`begin()` / `commit()` /
`rollback()`), connection pooling (`Pool`), and TLS 1.2/1.3.

## Install

```sh
npm install spyddb
```

## Server Docker image

Run the SpydDB server container from Docker Hub ([`nayem7663/spyddb`](https://hub.docker.com/r/nayem7663/spyddb)):

```sh
docker pull nayem7663/spyddb:0.1.0
```

## Connect

```ts
import { Client } from "spyddb";

const client = await Client.connect(
  "spydwire://127.0.0.1:5433?token_env=SPYD_TOKEN",
);
try {
  const result = await client.execute(
    "users | where active == true | pick id, email | sort id | take 10",
  );
  for (const row of result.dicts) console.log(row);
} finally {
  await client.close();
}
```

SCRAM-SHA-256 uses `user` and `password` (or `passwordEnv`) instead of a token:

```ts
const client = await Client.connect({
  host: "db.internal",
  port: 5433,
  user: "alice",
  passwordEnv: "SPYD_PASSWORD",
  ca: "/etc/spyd/ca.pem",
  serverName: "db.internal",
});
```

Connection string parameters: `token`, `token_env`, `user`, `password`,
`password_env`, `ca`, `server_name`, `client_cert`, `client_key`, `tls`,
`timeout`, `connect_timeout`. Unknown parameters are refused. Plaintext is
loopback-only on the server; use `ca` and a client certificate for mTLS.

## Big integers

SpydDB's `u64`, `i64`, and decimal mantissas can exceed
`Number.MAX_SAFE_INTEGER`. The client parses JSON itself and returns `bigint`
for values outside the safe range:

```ts
await client.execute("counters | insert { id: $1, value: $2 }", [
  new UIntValue(1, 64),
  18446744073709551615n,
]);
const row = (await client.execute("counters | get id=1 | pick value")).one();
console.log(typeof row.value === "bigint" ? row.value : row.value);
```

Pass a `bigint` for any integer that may be large; a plain unsafe `number`
is refused rather than silently rounded.

## Values

| TypeScript | SpydWire |
| --- | --- |
| `null` / `undefined` | `"Null"` |
| `boolean` | `{"Bool": ...}` |
| `bigint` / safe `number` | `{"U64": ...}` or `{"I64": ...}` |
| `number` (fractional) | `{"F64": ...}` |
| `string` | `{"String": ...}` |
| `Uint8Array` | `{"Bytes": [...]}` |
| `Date` | `{"Timestamp": microseconds}` |
| `Decimal` | not sent directly; use `DecimalParam` + `cast` |
| object / array | `{"Json": ...}` |
| `VectorValue` | `{"Vector": [...]}` |
| `GeoPoint` | `{"GeoPoint": {...}}` |
| `TextValue`, `Float32Value`, `UIntValue`, `IntValue`, `EnumName` | forced variants |

Decoding returns `bigint` for `u64`/`i64` outside the safe range, `Decimal` for
decimals, `Uint8Array` for bytes, `Date` for timestamps/dates (millisecond
precision; the wire carries microseconds), `GeoPoint`, and the enum *variant
name* resolved from the column type.

### Decimal parameters

The server's request decoder cannot carry `i128`, so a `{"Decimal": ...}`
parameter is rejected at the frame layer. Send text and cast:

```ts
await client.execute(
  "orders | insert { id: $1, total: cast($2 as decimal(12, 2)) }",
  [1, new DecimalParam("19.99", 12, 2)],
);
```

The ORM adds the cast automatically for `f.decimal()` fields.

## ORM

```ts
import { Database, Model, f, Decimal, sum, count } from "spyddb";

class User extends Model {
  static collection = "users";
  static fields = {
    id: f.u64({ primary: true, autoIncrement: true }),
    email: f.string(160, { unique: true, nullable: false }),
    name: f.string(80, { nullable: false }),
    balance: f.decimal(12, 2, { default: new Decimal(0n, 2) }),
    active: f.bool({ default: true }),
    joined: f.timestamp(),
  };
}

const db = Database.connect(
  "spydwire://127.0.0.1:5433?token_env=SPYD_TOKEN",
  { models: [User] },
);
await db.createAll();
await db.sync(); // additive changes; destructive needs { allowDestructive: true }

const user = await User.create({ email: "ada@example.test", name: "Ada" });
user.balance = new Decimal("12.50");
await user.save();

const rows = await User.where(User.col("active").eq(true))
  .orderBy("-name")
  .limit(20)
  .all();
const totals = await User.query()
  .aggregate(sum(User.col("balance")).as("total"), count().as("n"))
  .one();
```

Query builder:

- Comparisons: `eq`, `ne`, `lt`, `lte`, `gt`, `gte`; `null` becomes
  `is null` / `is not null`.
- `like`, `between`, `inList`, `notIn`, `isNull`, `isNotNull`.
- Boolean composition with `.and()`, `.or()`, `.not()`.
- Functions: `lower`, `upper`, `length`, `abs`, `round`, `coalesce`,
  `concat`, `contains`, `startsWith`, `endsWith`, `now`, `func`.
- Writes: `create`, `bulkCreate`, `save`, `delete`, `upsert`; query-level
  `update` and `delete`.
- Aggregates: `count`, `sum`, `avg`, `min`, `max`, `groupBy`, `aggregate`.
- Paging: `limit`, `offset`, `iterate(batchSize)` (async generator).
- `explain()` returns the plan lines.
- Joins and relations are not modelled; use `db.execute()` for SpydQL joins.

SpydQL spells limit/offset `take`/`skip`, projects with `pick`, and has no
`SELECT *`; the builder emits those.

### Schema and migrations

The server has no schema introspection over SpydWire. The ORM records the
definition it applied in `_spyd_orm_schema` and compares models against that
record. `createAll()` is idempotent: an existing collection with no record is
adopted as matching the model, because `if not exists` cannot inspect it. `sync()` applies additive changes (`add field`, `create index`);
destructive changes are refused unless `allowDestructive: true`, and changing
the storage layout is always refused.

```ts
import { Migration } from "spyddb";

await db.migrate([
  new Migration(
    "0001_create_users",
    ["create collection users { id: u64 primary, name: string(80) }"],
    ["drop collection if exists users"],
  ),
]);
```

Applied migrations live in `_spyd_orm_migrations` with a SHA-256 checksum;
changing a migration after it ran is refused. Interactive transactions are
supported on `Client` via `begin()`, `commit()`, and `rollback()`.

## Limitations

- No `DESCRIBE`; the ORM's recorded schema is the source of truth.
- One result per frame (8 MiB default); page with `take`/`skip`.
- Decimal parameters need `cast` (see above).
- Type changes drop and re-add a field; layout changes need a new collection.
- A write with `returning` carries values but **no column metadata**; use the
  row arrays or the ORM (it maps them by model field order).
- `cancel` is per connection. A promise-based caller cannot cancel its own
  in-flight statement; operator-side server cancellation is the reliable path.

## Tests

```sh
npm install --include=dev
npm test
node_modules/.bin/tsc --noEmit
```

The integration suite starts `target/debug/spyd-server` (or
`$SPYD_SERVER_BIN`) on a loopback port with a temporary data directory, token
credentials, and a generated SCRAM verifier. The TLS test needs `openssl`.
