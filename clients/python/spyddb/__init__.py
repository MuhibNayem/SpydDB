"""Official Python driver and ORM for SpydDB.

The driver speaks SpydWire directly: framed JSON over TCP, token or
SCRAM-SHA-256 authentication, TLS, and cancellation.  The ORM adds declarative
models, a SpydQL query builder, additive schema sync, and migrations.

    from spyddb import Client

    with Client.connect("spydwire://127.0.0.1:5433?token_env=SPYD_TOKEN") as client:
        result = client.execute("users | where active == true | pick email")
        print(result.dicts)
"""

from .async_client import AsyncClient, AsyncPool
from .auth import ScramClient
from .client import Client, Column, ConnectionOptions, Pool, PreparedStatement, Result
from .errors import (
    SpydAuthenticationError,
    SpydCancelledError,
    SpydConflictError,
    SpydConnectionError,
    SpydConstraintError,
    SpydError,
    SpydMultipleResultsError,
    SpydNoResultError,
    SpydPermissionError,
    SpydProtocolError,
    SpydQueryError,
    SpydResourceError,
    SpydSchemaError,
    SpydTimeoutError,
    SpydTypeError,
    SpydUnsupportedError,
    SpydValueError,
)
from .protocol import DEFAULT_MAX_FRAME_BYTES, crc32c
from .values import (
    ColumnType,
    DecimalParam,
    EnumName,
    Float32,
    GeoPoint,
    Int,
    Text,
    UInt,
    Vector,
    decode_value,
    encode_parameter,
    parse_type,
)
from . import orm
from .orm import AsyncDatabase, Database, Model, async_connect

connect = Database.connect

__all__ = [
    "AsyncClient",
    "AsyncDatabase",
    "AsyncPool",
    "Client",
    "Column",
    "ColumnType",
    "ConnectionOptions",
    "Database",
    "DecimalParam",
    "DEFAULT_MAX_FRAME_BYTES",
    "EnumName",
    "Float32",
    "GeoPoint",
    "Int",
    "Model",
    "Pool",
    "PreparedStatement",
    "Result",
    "ScramClient",
    "SpydAuthenticationError",
    "SpydCancelledError",
    "SpydConflictError",
    "SpydConnectionError",
    "SpydConstraintError",
    "SpydError",
    "SpydMultipleResultsError",
    "SpydNoResultError",
    "SpydPermissionError",
    "SpydProtocolError",
    "SpydQueryError",
    "SpydResourceError",
    "SpydSchemaError",
    "SpydTimeoutError",
    "SpydTypeError",
    "SpydUnsupportedError",
    "SpydValueError",
    "Text",
    "UInt",
    "Vector",
    "async_connect",
    "connect",
    "crc32c",
    "decode_value",
    "encode_parameter",
    "orm",
    "parse_type",
]
