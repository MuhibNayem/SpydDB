"""Exception hierarchy for SpydDB.

The server sends one flat ``message`` field; there is no error code.  The
classes below therefore classify by the stable prefixes that the engine adds
in ``SpydError::Display``.  Branch on the exception class, never on free-form
prose.
"""

from __future__ import annotations

from typing import Optional


class SpydError(Exception):
    """Base class for every failure raised by this package."""

    def __init__(
        self,
        message: str,
        *,
        query_id: Optional[int] = None,
        raw: Optional[str] = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.query_id = query_id
        self.raw = raw if raw is not None else message

    @property
    def retryable(self) -> bool:
        """Whether retrying the whole statement may succeed."""
        return False

    def __str__(self) -> str:
        return self.message


class SpydValueError(SpydError):
    """A Python value cannot be represented in the SpydWire value model."""


class SpydConnectionError(SpydError):
    """The transport failed.  The connection must be discarded."""


class SpydTimeoutError(SpydConnectionError):
    """A socket operation exceeded its deadline."""


class SpydProtocolError(SpydConnectionError):
    """The peer sent something that is not SpydWire."""


class SpydAuthenticationError(SpydError):
    """Token or SCRAM authentication was refused."""


class SpydQueryError(SpydError):
    """A statement reached the engine and failed."""

    @property
    def retryable(self) -> bool:
        text = self.raw.lower()
        return any(
            marker in text
            for marker in (
                "serialization conflict",
                "catalog changed",
                "after its snapshot",
                "cycle",
            )
        )


class SpydTypeError(SpydQueryError):
    """The engine refused a value for a column or parameter."""


class SpydPermissionError(SpydQueryError):
    """RBAC, RLS, or a tenant boundary refused the statement."""


class SpydResourceError(SpydQueryError):
    """A memory, row, time, or tenant quota budget was exceeded."""


class SpydConstraintError(SpydQueryError):
    """A primary key, unique index, or not-null constraint was violated."""


class SpydSchemaError(SpydQueryError):
    """A collection, field, or index does not exist or is invalid."""


class SpydCancelledError(SpydQueryError):
    """Execution was cancelled."""


class SpydConflictError(SpydQueryError):
    """A concurrent change conflicted with this transaction."""

    @property
    def retryable(self) -> bool:
        return True


class SpydUnsupportedError(SpydError):
    """The requested feature does not exist in this SpydDB build."""


class SpydNoResultError(SpydQueryError):
    """A query that required exactly one row found none."""


class SpydMultipleResultsError(SpydQueryError):
    """A query that required exactly one row found more."""


_CONSTRAINT_MARKERS = (
    "holds a row with",
    "unique index",
    "cannot be null",
    "cannot be both",
    "is not one of the variants",
    "does not fit",
    "has a fraction",
)


def classify_error(message: str, query_id: Optional[int] = None) -> SpydError:
    """Turn a wire error message into the most specific exception."""
    text = message.strip()
    lowered = text.lower()
    kwargs = {"query_id": query_id, "raw": text}

    if "cancelled" in lowered:
        return SpydCancelledError(text, **kwargs)
    if "serialization conflict" in lowered:
        return SpydConflictError(text, **kwargs)
    if "permission denied" in lowered or lowered.startswith("security error:"):
        return SpydPermissionError(text, **kwargs)
    if "resource budget exceeded" in lowered or "quota exceeded" in lowered:
        return SpydResourceError(text, **kwargs)
    if (
        lowered.startswith("schema error:")
        or "collection not found" in lowered
        or "there is no collection" in lowered
        or "there is no field" in lowered
        or "field '" in lowered
        or "has a field" in lowered
        or "has no field" in lowered
        or "there is no index" in lowered
        or ("index" in lowered and "does not exist" in lowered)
    ):
        return SpydSchemaError(text, **kwargs)
    if "type error:" in lowered:
        if any(marker in lowered for marker in _CONSTRAINT_MARKERS):
            return SpydConstraintError(text, **kwargs)
        return SpydTypeError(text, **kwargs)
    if any(marker in lowered for marker in _CONSTRAINT_MARKERS):
        return SpydConstraintError(text, **kwargs)
    return SpydQueryError(text, **kwargs)
