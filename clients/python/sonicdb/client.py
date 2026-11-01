"""The SonicWire client: connection, result, and pool."""

from __future__ import annotations

import socket
import ssl
import threading
import urllib.parse
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from typing import Any, Iterable, Iterator, Optional, Sequence

from .auth import ScramClient
from .errors import (
    SonicAuthenticationError,
    SonicConnectionError,
    SonicProtocolError,
    SonicTimeoutError,
    SonicValueError,
    classify_error,
)
from .protocol import DEFAULT_MAX_FRAME_BYTES, read_frame, write_frame
from .values import (
    ColumnType,
    decode_row,
    decode_value,
    encode_parameter,
    parse_type,
)

DEFAULT_PORT = 5433


@dataclass
class ConnectionOptions:
    """Everything needed to open one authenticated connection."""

    host: str = "127.0.0.1"
    port: int = DEFAULT_PORT
    token: Optional[str] = None
    token_env: Optional[str] = None
    user: Optional[str] = None
    password: Optional[str] = None
    password_env: Optional[str] = None
    ca: Optional[str] = None
    server_name: Optional[str] = None
    client_cert: Optional[str] = None
    client_key: Optional[str] = None
    tls: Optional[bool] = None
    timeout: float = 30.0
    connect_timeout: float = 10.0
    max_frame_bytes: int = DEFAULT_MAX_FRAME_BYTES
    _resolved_token: Optional[str] = field(default=None, repr=False)
    _resolved_password: Optional[str] = field(default=None, repr=False)

    @classmethod
    def parse(cls, url: str) -> "ConnectionOptions":
        """Parse ``sonicwire://host:port?token_env=...``.

        Supported parameters: ``token``, ``token_env``, ``user``, ``password``,
        ``password_env``, ``ca``, ``server_name``, ``client_cert``,
        ``client_key``, ``tls``, ``timeout``, ``connect_timeout``.
        """
        if not url.startswith("sonicwire://"):
            raise ValueError("a SonicWire URL must start with sonicwire://")
        parts = urllib.parse.urlsplit(url)
        if parts.scheme != "sonicwire":
            raise ValueError("a SonicWire URL must start with sonicwire://")
        if not parts.hostname:
            raise ValueError("a SonicWire URL needs a host")
        if parts.username is not None or parts.password is not None:
            raise ValueError(
                "put credentials in the query string, not in the authority"
            )
        try:
            port = parts.port if parts.port is not None else DEFAULT_PORT
        except ValueError as error:
            raise ValueError(str(error)) from error
        pairs = urllib.parse.parse_qsl(parts.query, keep_blank_values=True)
        parameters: dict[str, str] = {}
        for key, value in pairs:
            if key in parameters:
                raise ValueError(f"the connection parameter `{key}` appears twice")
            parameters[key] = value
        known = {
            "token",
            "token_env",
            "user",
            "password",
            "password_env",
            "ca",
            "server_name",
            "client_cert",
            "client_key",
            "tls",
            "timeout",
            "connect_timeout",
        }
        unknown = set(parameters) - known
        if unknown:
            raise ValueError(
                "unknown connection parameters: " + ", ".join(sorted(unknown))
            )
        options = cls(
            host=parts.hostname,
            port=port,
            token=parameters.get("token"),
            token_env=parameters.get("token_env"),
            user=parameters.get("user"),
            password=parameters.get("password"),
            password_env=parameters.get("password_env"),
            ca=parameters.get("ca"),
            server_name=parameters.get("server_name"),
            client_cert=parameters.get("client_cert"),
            client_key=parameters.get("client_key"),
            timeout=float(parameters.get("timeout", 30.0)),
            connect_timeout=float(parameters.get("connect_timeout", 10.0)),
        )
        if "tls" in parameters:
            options.tls = parameters["tls"].lower() in ("1", "true", "yes", "require")
        return options

    @property
    def use_tls(self) -> bool:
        if self.tls is not None:
            return self.tls
        return self.ca is not None or self.client_cert is not None

    def resolved_token(self) -> Optional[str]:
        if self._resolved_token is not None:
            return self._resolved_token
        if self.token is not None and self.token_env is not None:
            raise ValueError("give `token` or `token_env`, not both")
        if self.token_env is not None:
            import os

            try:
                return os.environ[self.token_env]
            except KeyError as error:
                raise ValueError(
                    f"the token environment variable `{self.token_env}` is not set"
                ) from error
        return self.token

    def resolved_password(self) -> Optional[str]:
        if self._resolved_password is not None:
            return self._resolved_password
        if self.password is not None and self.password_env is not None:
            raise ValueError("give `password` or `password_env`, not both")
        if self.password_env is not None:
            import os

            try:
                return os.environ[self.password_env]
            except KeyError as error:
                raise ValueError(
                    f"the password environment variable `{self.password_env}` is not set"
                ) from error
        return self.password

    def validate(self) -> None:
        token = self.resolved_token()
        if token is not None and self.user is not None:
            raise ValueError("give a token or a user/password, not both")
        if token is None and self.user is None:
            raise ValueError("a connection needs a token or a SCRAM user")
        if self.user is not None and self.resolved_password() is None:
            raise ValueError("SCRAM authentication needs a password")
        if self.use_tls and not self.server_name and not _is_ip(self.host):
            # rustls verifies the name in the certificate; the host is the
            # natural default, exactly like the official Rust client.
            self.server_name = self.host
        if self.client_key is not None and self.client_cert is None:
            raise ValueError("a client key needs a client certificate")
        if self.max_frame_bytes < 1024:
            raise ValueError("max_frame_bytes is too small")


@dataclass(frozen=True)
class Column:
    """One result column."""

    name: str
    data_type: str
    type: ColumnType


@dataclass
class Result:
    """One successful statement."""

    columns: list[Column]
    rows: list[tuple[Any, ...]]
    affected: int = 0
    message: Optional[str] = None
    query_id: Optional[int] = None

    @property
    def column_names(self) -> list[str]:
        return [column.name for column in self.columns]

    @property
    def dicts(self) -> list[dict[str, Any]]:
        names = self.column_names
        return [dict(zip(names, row)) for row in self.rows]

    def first(self) -> Optional[dict[str, Any]]:
        rows = self.dicts
        return rows[0] if rows else None

    def one(self) -> dict[str, Any]:
        from .errors import SonicMultipleResultsError, SonicNoResultError

        rows = self.dicts
        if not rows:
            raise SonicNoResultError("the statement returned no row")
        if len(rows) > 1:
            raise SonicMultipleResultsError(
                f"the statement returned {len(rows)} rows; exactly one was expected"
            )
        return rows[0]

    def scalar(self) -> Any:
        row = self.one()
        if len(row) != 1:
            raise SonicValueError(
                f"the statement returned {len(row)} columns; exactly one was expected"
            )
        return next(iter(row.values()))

    def __len__(self) -> int:
        return len(self.rows)

    def __iter__(self) -> Iterator[dict[str, Any]]:
        return iter(self.dicts)

    def __repr__(self) -> str:
        return (
            f"Result(columns={self.column_names!r}, rows={len(self.rows)}, "
            f"affected={self.affected}, message={self.message!r})"
        )


def _is_ip(host: str) -> bool:
    try:
        socket.inet_pton(socket.AF_INET, host)
        return True
    except OSError:
        pass
    try:
        socket.inet_pton(socket.AF_INET6, host)
        return True
    except OSError:
        return False


class Client:
    """One authenticated SonicWire connection.

    A client serialises its statements: the server answers frames in order and
    runs one statement at a time per connection.  Use :class:`Pool` for
    concurrency.
    """

    def __init__(self, options: ConnectionOptions) -> None:
        options.validate()
        self.options = options
        self._socket: Optional[socket.socket] = None
        self._lock = threading.RLock()
        self._next_id = 0
        self._closed = False
        self._connect()

    @classmethod
    def connect(
        cls,
        target: str | ConnectionOptions | None = None,
        **overrides: Any,
    ) -> "Client":
        if isinstance(target, ConnectionOptions):
            options = replace(target, **overrides) if overrides else target
        elif isinstance(target, str):
            options = ConnectionOptions.parse(target)
            if overrides:
                options = replace(options, **overrides)
        else:
            options = ConnectionOptions(**overrides)
        return cls(options)

    # -- lifecycle ---------------------------------------------------------

    def _connect(self) -> None:
        options = self.options
        try:
            raw = socket.create_connection(
                (options.host, options.port), timeout=options.connect_timeout
            )
        except OSError as error:
            raise SonicConnectionError(
                f"cannot connect to {options.host}:{options.port}: {error}"
            ) from error
        raw.settimeout(options.timeout)
        try:
            if options.use_tls:
                context = ssl.create_default_context(ssl.Purpose.SERVER_AUTH)
                context.minimum_version = ssl.TLSVersion.TLSv1_2
                if options.ca is not None:
                    context.load_verify_locations(options.ca)
                if options.client_cert is not None:
                    context.load_cert_chain(options.client_cert, options.client_key)
                hostname = options.server_name or options.host
                raw = context.wrap_socket(raw, server_hostname=hostname)
            self._socket = raw
            self._authenticate()
        except Exception:
            try:
                raw.close()
            except OSError:
                pass
            self._socket = None
            raise

    def _authenticate(self) -> None:
        token = self.options.resolved_token()
        if token is not None:
            self._send({"type": "authenticate", "token": token})
            response = self._receive()
            kind = response["type"]
            if kind == "authenticated":
                return
            if kind == "error":
                raise SonicAuthenticationError(response.get("message", "authentication failed"))
            raise SonicProtocolError(f"unexpected response to authenticate: {kind}")
        user = self.options.user
        password = self.options.resolved_password()
        assert user is not None and password is not None
        scram = ScramClient(user, password)
        client_first = scram.start()
        self._send(
            {"type": "start_scram", "user": user, "client_first": client_first}
        )
        challenge = self._receive()
        if challenge["type"] == "error":
            raise SonicAuthenticationError(challenge.get("message", "authentication failed"))
        if challenge["type"] != "scram_challenge":
            raise SonicProtocolError(
                f"unexpected response to start_scram: {challenge['type']}"
            )
        server_first = challenge["server_first"]
        client_final, proof = scram.finish(server_first)
        self._send(
            {"type": "scram_proof", "proof": proof, "client_final": client_final}
        )
        done = self._receive()
        if done["type"] == "error":
            raise SonicAuthenticationError(done.get("message", "authentication failed"))
        if done["type"] != "scram_authenticated":
            raise SonicProtocolError(
                f"unexpected response to scram_proof: {done['type']}"
            )
        scram.verify(done.get("server_final", ""))

    def close(self) -> None:
        """Close the connection.  Idempotent."""
        with self._lock:
            self._closed = True
            sock, self._socket = self._socket, None
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass

    @property
    def closed(self) -> bool:
        return self._closed or self._socket is None

    def __enter__(self) -> "Client":
        return self

    def __exit__(self, *exc_info: Any) -> None:
        self.close()

    # -- requests ----------------------------------------------------------

    def execute(
        self,
        sql: str,
        parameters: Optional[Sequence[Any]] = None,
        *,
        timeout: Optional[float] = None,
    ) -> Result:
        """Run exactly one SonicQL statement.

        ``parameters`` are positional and numbered from ``$1``.  A Decimal is
        refused because the SonicWire request decoder cannot carry ``i128``;
        send its text and use ``cast($n as decimal(p, s))``.
        """
        if not isinstance(sql, str) or not sql.strip():
            raise ValueError("a statement cannot be empty")
        encoded = [encode_parameter(value) for value in (parameters or ())]
        with self._lock:
            try:
                return self._execute_locked(sql, encoded, timeout)
            except SonicConnectionError:
                self.close()
                raise

    def _execute_locked(
        self,
        sql: str,
        encoded: list[Any],
        timeout: Optional[float],
    ) -> Result:
        self._ensure_open()
        query_id = self._allocate_id()
        previous = None
        if timeout is not None:
            previous = self._socket.gettimeout()
            self._socket.settimeout(timeout)
        try:
            self._send(
                {
                    "type": "query",
                    "id": query_id,
                    "sql": sql,
                    "parameters": encoded,
                }
            )
            while True:
                response = self._receive()
                kind = response["type"]
                if kind == "result":
                    if response["id"] != query_id:
                        raise SonicProtocolError(
                            "the server answered a different query identifier"
                        )
                    return self._result(response)
                if kind == "error":
                    identifier = response.get("id")
                    if identifier is None:
                        raise SonicProtocolError(
                            "the server could not decode the request: "
                            + response.get("message", "unknown error")
                        )
                    if identifier != query_id:
                        raise SonicProtocolError(
                            "the server reported an error for another query"
                        )
                    raise classify_error(response["message"], query_id)
                if kind in ("pong", "cancelled"):
                    continue
                raise SonicProtocolError(f"unexpected response `{kind}`")
        finally:
            if timeout is not None and self._socket is not None:
                self._socket.settimeout(previous)

    def ping(self) -> None:
        """Check that the connection is alive."""
        with self._lock:
            try:
                self._ensure_open()
                self._send({"type": "ping"})
                response = self._receive()
            except SonicConnectionError:
                self.close()
                raise
            if response["type"] != "pong":
                raise SonicProtocolError(
                    f"unexpected response to ping: {response['type']}"
                )

    def cancel(self, query_id: int) -> bool:
        """Ask the server to cancel a query on this connection.

        Because this client is synchronous, the statement is normally already
        finished by the time the frame is read.  Server-side cancellation is
        the reliable path.
        """
        with self._lock:
            self._ensure_open()
            self._send({"type": "cancel", "id": int(query_id)})
            response = self._receive()
            if response["type"] != "cancelled" or response["id"] != int(query_id):
                raise SonicProtocolError("unexpected response to cancel")
            return bool(response["found"])

    @property
    def last_query_id(self) -> int:
        return self._next_id

    # -- internals ---------------------------------------------------------

    def _allocate_id(self) -> int:
        self._next_id = self._next_id % (2**64 - 1) + 1
        return self._next_id

    def _ensure_open(self) -> None:
        if self._socket is None:
            raise SonicConnectionError("the connection is closed")

    def _send(self, message: dict[str, Any]) -> None:
        self._ensure_open()
        write_frame(self._socket, message)

    def _receive(self) -> dict[str, Any]:
        self._ensure_open()
        return read_frame(self._socket, self.options.max_frame_bytes)

    def _result(self, response: dict[str, Any]) -> Result:
        columns = []
        for column in response.get("columns", []):
            raw_type = column.get("data_type", "")
            columns.append(
                Column(
                    name=column["name"],
                    data_type=raw_type,
                    type=parse_type(raw_type),
                )
            )
        rows = []
        for row in response.get("rows", []):
            if len(columns) == len(row):
                rows.append(decode_row(row, (column.type for column in columns)))
            else:
                # A write with `returning` has values but no column metadata.
                rows.append(tuple(decode_value(value) for value in row))
        return Result(
            columns=columns,
            rows=rows,
            affected=int(response.get("affected", 0)),
            message=response.get("message"),
            query_id=response.get("id"),
        )


class Pool:
    """A bounded, lazy, thread-safe pool of authenticated clients."""

    def __init__(
        self,
        options: ConnectionOptions | str,
        *,
        max_idle: int = 8,
        max_size: Optional[int] = None,
        validate_on_checkout: bool = True,
        checkout_timeout: float = 30.0,
    ) -> None:
        if isinstance(options, str):
            options = ConnectionOptions.parse(options)
        options.validate()
        self.options = options
        self.max_idle = max(0, max_idle)
        self.max_size = max_size
        self.validate_on_checkout = validate_on_checkout
        self.checkout_timeout = checkout_timeout
        self._idle: list[Client] = []
        self._total = 0
        self._condition = threading.Condition()
        self._closed = False

    @contextmanager
    def checkout(self) -> Iterator[Client]:
        client = self._acquire()
        broken = False
        try:
            yield client
        except (SonicConnectionError, SonicProtocolError):
            broken = True
            raise
        finally:
            self._release(client, broken)

    def _acquire(self) -> Client:
        while True:
            with self._condition:
                if self._closed:
                    raise SonicConnectionError("the pool is closed")
                if self._idle:
                    client = self._idle.pop()
                elif self.max_size is None or self._total < self.max_size:
                    self._total += 1
                    client = None
                else:
                    if not self._condition.wait(self.checkout_timeout):
                        raise SonicTimeoutError("no pooled connection became available")
                    continue
            if client is None:
                try:
                    return Client(self.options)
                except Exception:
                    with self._condition:
                        self._total -= 1
                        self._condition.notify()
                    raise
            if not self.validate_on_checkout:
                return client
            try:
                client.ping()
                return client
            except SonicConnectionError:
                client.close()
                with self._condition:
                    self._total -= 1
                    self._condition.notify()
                continue

    def _release(self, client: Client, broken: bool) -> None:
        with self._condition:
            if self._closed or broken or client.closed or len(self._idle) >= self.max_idle:
                self._total -= 1
                self._condition.notify()
                close = True
            else:
                self._idle.append(client)
                self._condition.notify()
                close = False
        if close:
            client.close()

    def close(self) -> None:
        with self._condition:
            self._closed = True
            idle, self._idle = self._idle, []
            self._total -= len(idle)
            self._condition.notify_all()
        for client in idle:
            client.close()

    def __enter__(self) -> "Pool":
        return self

    def __exit__(self, *exc_info: Any) -> None:
        self.close()

    def __repr__(self) -> str:
        with self._condition:
            return f"Pool(idle={len(self._idle)}, total={self._total})"


__all__ = [
    "Client",
    "Column",
    "ConnectionOptions",
    "Pool",
    "Result",
]
