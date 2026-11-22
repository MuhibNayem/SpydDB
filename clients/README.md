# Official SonicDB clients

SonicDB speaks **SonicWire** (framed JSON over TCP with token or
SCRAM-SHA-256 authentication, TLS, and cancellation) and an authenticated
**HTTP query API**. These packages implement that protocol surface directly;
none needs a Rust toolchain at runtime, and none wraps the `sonic-cli` binary.

| Package | Path | Transport | ORM |
| --- | --- | --- | --- |
| `sonicdb` (Python) | [`python/`](./python) | sync SonicWire, thread-safe pool | declarative models, query builder, schema sync, migrations |
| `@sonicdb/client` (TypeScript) | [`typescript/`](./typescript) | async SonicWire, promise-based pool | declarative models, query builder, schema sync, migrations |
| `sonicdb-client` (Java 21) | [`java/`](./java) | HTTPS + JSON, native SonicQL | none: typed values and rows, no SQL/JDBC |

## Quick start

Python:

```python
from sonicdb.orm import Database, Model, UInt64, String

class User(Model):
    __collection__ = "users"
    id = UInt64(primary=True, auto_increment=True)
    email = String(160, unique=True, nullable=False)

db = Database.connect("sonicwire://127.0.0.1:5433?token_env=SONIC_TOKEN",
                      models=[User])
db.create_all()
User.create(email="ada@example.test")
```

TypeScript:

```ts
import { Database, Model, f } from "@sonicdb/client";

class User extends Model {
  static collection = "users";
  static fields = {
    id: f.u64({ primary: true, autoIncrement: true }),
    email: f.string(160, { unique: true, nullable: false }),
  };
}

const db = Database.connect(
  "sonicwire://127.0.0.1:5433?token_env=SONIC_TOKEN",
  { models: [User] },
);
await db.createAll();
await User.create({ email: "ada@example.test" });
```

Java (native SonicQL, no SQL dialect):

```java
try (SonicClient client = SonicClient.builder()
        .endpoint("https://127.0.0.1:8080")
        .tokenFromEnv("SONIC_TOKEN")
        .ca(Path.of("ca.crt"))
        .build()) {
    SonicResult result = client.query(
            "users | where email == $1 | pick id, email",
            SonicValue.string("ada@example.test"));
    long id = result.row(0).getLong("id");
}
```

## What the server does not support yet

These are engine/protocol limits, not driver choices:

- **No network transactions.** `BEGIN`/`COMMIT`/`ROLLBACK` parse but return
  "not available"; SonicWire has no transaction messages. Both ORMs expose
  `transaction()` and raise a clear `SonicUnsupportedError`. Each statement is
  autocommit.
- **No schema introspection.** There is no `DESCRIBE`/`SHOW`. Both ORMs record
  the schema they applied in `_sonic_orm_schema` and diff against that record.
- **Decimal parameters are not decodable by the server.** Serde's internally
  tagged request buffer has no `i128`, so `{"Decimal": ...}` is rejected at the
  frame layer. Send the text and cast:
  `price: cast($1 as decimal(12, 2))`. The ORMs do this automatically.
- **One result per frame, 8 MiB default.** Use `take`/`skip` (not `limit`) and
  page. There is no server-side cursor.
- **No `SELECT *`.** SonicQL projects with `pick`; the ORMs enumerate fields.
- **Column type changes** are drop + re-add, which loses the column's data; the
  ORMs gate that behind `allow_destructive`.
- **Storage layout** (row vs column) is fixed when a collection is created.

## Value representations

SonicWire uses serde's externally tagged values, not bare JSON scalars:

```json
{"U64": 2}
{"String": "Ada"}
{"Decimal": {"mantissa": 1999, "scale": 2}}
{"Bytes": [222, 173, 190, 239]}
{"Timestamp": 1700000000000000}
{"Date": 19723}
{"Json": {"any": "document"}}
{"Vector": [0.1, 0.2]}
{"GeoPoint": {"lat": 23.81, "lng": 90.41}}
{"Enum": 0}
"Null"
```

`columns[].data_type` is Rust's `Debug` rendering, for example
`String { max_len: Some(160) }` — not `string(160)`. Both clients parse it.

## Tests

Python:

```sh
cd clients/python
python3 -m unittest discover -s tests -t . -v
```

TypeScript:

```sh
cd clients/typescript
npm install --include=dev
npm test
npx tsc --noEmit
```

Java:

```sh
cd clients/java
mvn test          # live tests need SONIC_URL, SONIC_TOKEN, SONIC_CA
```

The Python and TypeScript integration suites start `target/debug/sonic-server`
(or `$SONIC_SERVER_BIN`) on a loopback port with a temporary data directory,
token credentials, and a generated SCRAM verifier. TLS tests generate a
throwaway CA with `openssl`. The Java suite runs against a live `SONIC_URL`
and is skipped when it is unset.
