"""Official Python driver and ORM for SonicDB.

The driver speaks SonicWire directly: framed JSON over TCP, token or
SCRAM-SHA-256 authentication, TLS, and cancellation.  The ORM adds declarative
models, a SonicQL query builder, additive schema sync, and migrations.

    from sonicdb import Client

    with Client.connect("sonicwire://127.0.0.1:5433?token_env=SONIC_TOKEN") as client:
        result = client.execute("users | where active == true | pick email")
        print(result.dicts)
"""

from .auth import ScramClient
from .client import Client, Column, ConnectionOptions, Pool, Result
from .errors import (
    SonicAuthenticationError,
    SonicCancelledError,
    SonicConflictError,
    SonicConnectionError,
    SonicConstraintError,
    SonicError,
    SonicMultipleResultsError,
    SonicNoResultError,
    SonicPermissionError,
    SonicProtocolError,
    SonicQueryError,
    SonicResourceError,
    SonicSchemaError,
    SonicTimeoutError,
    SonicTypeError,
    SonicUnsupportedError,
    SonicValueError,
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
from .orm import Database, Model

connect = Database.connect

__all__ = [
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
    "Result",
    "ScramClient",
    "SonicAuthenticationError",
    "SonicCancelledError",
    "SonicConflictError",
    "SonicConnectionError",
    "SonicConstraintError",
    "SonicError",
    "SonicMultipleResultsError",
    "SonicNoResultError",
    "SonicPermissionError",
    "SonicProtocolError",
    "SonicQueryError",
    "SonicResourceError",
    "SonicSchemaError",
    "SonicTimeoutError",
    "SonicTypeError",
    "SonicUnsupportedError",
    "SonicValueError",
    "Text",
    "UInt",
    "Vector",
    "connect",
    "crc32c",
    "decode_value",
    "encode_parameter",
    "orm",
    "parse_type",
]
