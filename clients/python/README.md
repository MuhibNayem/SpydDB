# SonicDB Python driver and ORM

The official Python client for [SonicDB](../../README.md). It has no runtime
dependencies: the frame layer, CRC-32C, SCRAM-SHA-256, TLS, the value codec,
the ORM, and migrations use only the standard library.

## Install

```sh
pip install ./clients/python
```

## Connect

```python
from sonicdb import Client

with Client.connect(
    "sonicwire://127.0.0.1:5433?token_env=SONIC_TOKEN"
) as client:
    result = client.execute(
        "users | where active == true | pick id, email | sort id | take 10"
    )
    for row in result.dicts:
        print(row)
```

SCRAM-SHA-256 is selected with `user` and `password` (or `password_env`)
instead of a token:

```python
client = Client.connect(
    "sonicwire://db.internal:5433?user=alice&password_env=SONIC_PASSWORD"
    "&ca=/etc/sonic/ca.pem&server_name=db.internal"
)
```

Connection string parameters: `token`, `token_env`, `user`, `password`,
`password_env`, `ca`, `server_name`, `client_cert`, `client_key`, `tls`,
`timeout`, `connect_timeout`. Unknown parameters are refused. Plaintext is
only accepted by the server on a loopback address; supply `ca` (and the client
certificate for mTLS) elsewhere.

## Values

Parameters are positional (`$1`, `$2`, …) and may be written as Python values:

| Python | SonicWire |
| --- | --- |
| `None` | `"Null"` |
| `bool` | `{"Bool": ...}` |
| `int` | `{"U64": ...}` or `{"I64": ...}` |
| `float` | `{"F64": ...}` |
| `str` | `{"String": ...}` |
| `bytes` | `{"Bytes": [...]}` |
| `datetime` | `{"Timestamp": microseconds}` |
| `date` | `{"Date": days}` |
| `dict`, `list` | `{"Json": ...}` |
| `sonicdb.Vector` | `{"Vector": [...]}` |
| `sonicdb.GeoPoint` | `{"GeoPoint": {...}}` |
| `sonicdb.Text`, `Float32`, `UInt`, `Int`, `EnumName` | forced variants |

Results are decoded to `int`, `float`, `str`, `bytes`, `datetime` (UTC),
`date`, `decimal.Decimal`, `list`, `dict`, `GeoPoint`, and the enum *variant
name* (resolved from the column type).

### Decimal parameters

The current SonicWire request decoder cannot carry `i128`, so a
`{"Decimal": ...}` parameter is rejected at the frame layer. Send the decimal
as text and cast it:

```python
client.execute(
    "orders | insert { id: $1, total: cast($2 as decimal(12, 2)) }",
    [1, "19.99"],
)
```

`sonicdb.DecimalParam` carries the precision and scale for this purpose. The
ORM adds the cast automatically.

## Driver features

- `Client`: serialized requests, one connection, query IDs, ping, cancel.
- `Pool`: bounded lazy pool, LIFO reuse, optional ping on checkout, discards
  broken connections.
- `Result`: `rows`, `dicts`, `first()`, `one()`, `scalar()`.
- Typed errors: `SonicAuthenticationError`, `SonicTypeError`,
  `SonicConstraintError`, `SonicConflictError`, `SonicPermissionError`,
  `SonicResourceError`, `SonicSchemaError`, `SonicCancelledError`, …
- `ConnectionOptions.parse` for `sonicwire://` URLs.
- TLS 1.2/1.3 with a CA, SNI/server name, and optional client certificate.

## ORM

```python
from decimal import Decimal
from sonicdb.orm import (
    Database, Model, UInt64, String, Decimal, Bool, Timestamp, Index,
)

class User(Model):
    __collection__ = "users"
    id = UInt64(primary=True, auto_increment=True)
    email = String(160, unique=True, nullable=False)
    name = String(80, nullable=False)
    balance = Decimal(12, 2, default=Decimal("0"))
    active = Bool(default=True)
    joined = Timestamp()

database = Database.connect(
    "sonicwire://127.0.0.1:5433?token_env=SONIC_TOKEN",
    models=[User],
)
database.create_all()          # create collection + indexes
database.sync()                # additive changes; destructive needs a flag

user = User.create(email="ada@example.test", name="Ada")
user.balance = Decimal("12.50")
user.save()

adults = (
    User.where((User.active == True) & (User.name != ""))
    .order_by(User.name.asc())
    .limit(20)
    .all()
)
print(User.get(id=user.id), User.count())
print(
    User.query()
    .aggregate(sum(User.balance).as_("total"), count().as_("n"))
    .rows()
)
```

### Query builder

- Comparisons: `==`, `!=`, `<`, `<=`, `>`, `>=`; `None` becomes
  `is null` / `is not null`.
- `like`, `between`, `in_`, `not_in`, `is_null`, `is_not_null`.
- Boolean composition with `&`, `|`, `~`.
- Functions: `lower`, `upper`, `length`, `abs`, `round`, `coalesce`,
  `concat`, `contains`, `starts_with`, `ends_with`, `now`, and `func(name, …)`.
- Writes: `create`, `bulk_create`, `save`, `delete`, `upsert`.
- Query writes: `query.update(...)`, `query.delete()`.
- Aggregates: `count`, `sum`, `avg`, `min`, `max`, `.group_by(...)`,
  `.aggregate(...)`, `.rows()`.
- Paging: `.limit()`, `.offset()`, `.iterate(batch_size=...)`.
- `.explain()` for the plan.

SonicQL has no `LIMIT`, `OFFSET`, `SELECT *`, or `HAVING`; the builder emits
`take`, `skip`, explicit `pick`, and `where` after aggregation.

### Schema and migrations

The server has no schema introspection over SonicWire. The ORM records the
definition it applied in `_sonic_orm_schema` and compares that record with the
models. `create_all()` is idempotent: because it cannot inspect an existing
collection, a collection that has no record is adopted as matching the model
(the `if not exists` creation is a no-op and indexes are added). `sync()` applies additive changes (`add field`, `create index`).
Destructive changes (drop/change a field, drop an index, change the primary
key, change the storage layout) are refused unless
`allow_destructive=True`, and a layout change is always refused because it
needs a new collection and a copy.

```python
from sonicdb.orm import Migration

database.migrate([
    Migration(
        "0001_create_users",
        ["create collection users { id: u64 primary, name: string(80) }"],
        ["drop collection if exists users"],
    ),
])
```

Applied migrations are recorded in `_sonic_orm_migrations` with a SHA-256
checksum; changing a migration after it ran is refused. SonicWire has no
transaction messages, so a migration that fails halfway leaves the earlier
statements committed. Keep each migration small.

## Not supported by the server yet

- Network transactions: `BEGIN`/`COMMIT`/`ROLLBACK` parse but are refused.
  `Database.transaction()` raises `SonicUnsupportedError`.
- Schema introspection and `DESCRIBE`.
- Server-side pagination of one result: a response must fit the 8 MiB frame.
  Use `take`/`skip` and `iterate`.
- `pick *`.
- A write with `returning` carries values but **no column metadata**; use the
  row tuples or the ORM (it maps them by model field order).
- `cancel` is per connection. A synchronous caller cannot cancel its own
  in-flight statement; operator-side `ServerHandle::cancel` is the reliable
  path.
- Decimal parameters, as described above.
- Column type changes; drop and re-add creates a new field.

## Tests

```sh
cd clients/python
python3 -m unittest discover -s tests -v
```

The integration tests start `target/debug/sonic-server` on a loopback port
with a temporary data directory, token credentials, and a generated SCRAM
verifier. Set `SONIC_SERVER_BIN` to use another binary; the tests skip when no
binary exists.
