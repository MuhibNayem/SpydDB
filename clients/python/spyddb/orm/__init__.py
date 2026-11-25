"""The SpydDB ORM.

Quick start::

    from spyddb.orm import Database, Model, String, UInt64, Bool

    class User(Model):
        __collection__ = "users"
        id = UInt64(primary=True, auto_increment=True)
        email = String(160, unique=True, nullable=False)
        active = Bool(default=True)

    db = Database.connect("spydwire://127.0.0.1:5433?token_env=SPYD_TOKEN")
    db.create_all([User])
    user = User.create(email="ada@example.test")
    print(User.get(id=user.id), User.count())
"""

from .async_db import (
    AsyncDatabase,
    AsyncMigrator,
    AsyncQuery,
    AsyncSchemaManager,
    async_connect,
)
from .database import Database, connect
from .expression import (
    Aggregate,
    Column,
    Expression,
    Order,
    abs,
    avg,
    coalesce,
    concat,
    contains,
    count,
    ends_with,
    func,
    length,
    lower,
    max,
    min,
    now,
    raw,
    round,
    starts_with,
    sum,
    upper,
)
from .fields import (
    NOW,
    UNSET,
    Bool,
    BoundValue,
    Bytes,
    Date,
    Decimal,
    Enum,
    Field,
    Float32,
    Float64,
    GeoPoint,
    GeoPointValue,
    Index,
    Int8,
    Int16,
    Int32,
    Int64,
    Json,
    String,
    Text,
    Timestamp,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Vector,
)
from .migrations import Migration, Migrator
from .model import Model, ModelMeta, registered_models
from .query import Query
from .schema import SchemaChange, SchemaManager

__all__ = [
    "Aggregate",
    "AsyncDatabase",
    "AsyncMigrator",
    "AsyncQuery",
    "AsyncSchemaManager",
    "Bool",
    "BoundValue",
    "Bytes",
    "Column",
    "Database",
    "Date",
    "Decimal",
    "Enum",
    "Expression",
    "Field",
    "Float32",
    "Float64",
    "GeoPoint",
    "GeoPointValue",
    "Index",
    "Int8",
    "Int16",
    "Int32",
    "Int64",
    "Json",
    "Migration",
    "Migrator",
    "Model",
    "ModelMeta",
    "NOW",
    "Order",
    "Query",
    "SchemaChange",
    "SchemaManager",
    "String",
    "Text",
    "Timestamp",
    "UInt8",
    "UInt16",
    "UInt32",
    "UInt64",
    "UNSET",
    "Vector",
    "abs",
    "async_connect",
    "avg",
    "coalesce",
    "concat",
    "connect",
    "contains",
    "count",
    "ends_with",
    "func",
    "length",
    "lower",
    "max",
    "min",
    "now",
    "raw",
    "registered_models",
    "round",
    "starts_with",
    "sum",
    "upper",
]
