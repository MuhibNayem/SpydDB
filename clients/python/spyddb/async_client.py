"""Native asyncio SpydWire client and bounded async connection pool."""

from __future__ import annotations

import asyncio
import socket
import struct
from contextlib import asynccontextmanager
from dataclasses import replace
from typing import Any, AsyncIterator, Generator, Optional, Sequence

from .auth import ScramClient
from .binary import BinaryWriter, decode_binary_response, encode_request_frame
from .client import (
    Column,
    ConnectionOptions,
    PreparedStatement,
    Result,
    build_result,
    build_ssl_context,
    is_prepared_expired,
)
from .errors import (
    SpydAuthenticationError,
    SpydConnectionError,
    SpydProtocolError,
    SpydTimeoutError,
    classify_error,
)
from .protocol import (
    HEADER_BYTES,
    MAGIC,
    MAGIC_V2,
    decode_frame_versioned,
    loads,
)
from .values import parse_type


class _ConnectContext:
    """Supports both ``await AsyncClient.connect(...)`` and ``async with AsyncClient.connect(...)``."""

    def __init__(self, target: str | ConnectionOptions | None, overrides: dict[str, Any]) -> None:
        if isinstance(target, ConnectionOptions):
            options = replace(target, **overrides) if overrides else target
        elif isinstance(target, str):
            options = ConnectionOptions.parse(target)
            if overrides:
                options = replace(options, **overrides)
        else:
            options = ConnectionOptions(**overrides)
        self._options = options
        self._client: Optional[AsyncClient] = None

    def __await__(self) -> Generator[Any, None, "AsyncClient"]:
        return self._open().__await__()

    async def _open(self) -> "AsyncClient":
        client = AsyncClient(self._options)
        await client._connect()
        return client

    async def __aenter__(self) -> "AsyncClient":
        self._client = await self._open()
        return self._client

    async def __aexit__(self, *exc_info: Any) -> None:
        if self._client is not None:
            await self._client.close()


async def _wait_timeout(coro: Any, timeout: Optional[float], message: str) -> Any:
    if timeout is None or timeout <= 0:
        return await coro
    try:
        return await asyncio.wait_for(coro, timeout=timeout)
    except (TimeoutError, asyncio.TimeoutError) as error:
        raise SpydTimeoutError(message) from error


class AsyncClient:
    """One non-blocking asyncio SpydWire connection (``SPD2`` binary with ``SPD1`` fallback)."""

    def __init__(self, options: ConnectionOptions) -> None:
        options.validate()
        self.options = options
        self._reader: Optional[asyncio.StreamReader] = None
        self._writer: Optional[asyncio.StreamWriter] = None
        self._lock = asyncio.Lock()
        self._next_id = 0
        self._closed = False
        self._writer_codec = BinaryWriter()

    @classmethod
    def connect(
        cls,
        target: str | ConnectionOptions | None = None,
        **overrides: Any,
    ) -> _ConnectContext:
        """Open a non-blocking asyncio connection via ``await`` or ``async with``."""
        return _ConnectContext(target, overrides)

    # -- lifecycle ---------------------------------------------------------

    async def _connect(self) -> None:
        options = self.options
        ssl_context = build_ssl_context(options) if options.use_tls else None
        server_hostname = (
            (options.server_name or options.host) if options.use_tls else None
        )
        stream_limit = max(65536, options.max_frame_bytes + HEADER_BYTES)
        try:
            reader, writer = await _wait_timeout(
                asyncio.open_connection(
                    options.host,
                    options.port,
                    ssl=ssl_context,
                    server_hostname=server_hostname,
                    limit=stream_limit,
                ),
                options.connect_timeout,
                "timed out connecting to SpydDB server",
            )
        except SpydTimeoutError as error:
            raise SpydConnectionError(
                f"cannot connect to {options.host}:{options.port}: {error}"
            ) from error
        except OSError as error:
            raise SpydConnectionError(
                f"cannot connect to {options.host}:{options.port}: {error}"
            ) from error

        sock = writer.get_extra_info("socket")
        if sock is not None:
            try:
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass

        self._reader = reader
        self._writer = writer
        try:
            await self._authenticate()
        except BaseException:
            self._abort_now()
            raise

    async def _authenticate(self) -> None:
        token = self.options.resolved_token()
        if token is not None:
            await self._send({"type": "authenticate", "token": token})
            response = await self._receive()
            kind = response["type"]
            if kind == "authenticated":
                return
            if kind == "error":
                raise SpydAuthenticationError(
                    response.get("message", "authentication failed")
                )
            raise SpydProtocolError(f"unexpected response to authenticate: {kind}")

        user = self.options.user
        password = self.options.resolved_password()
        assert user is not None and password is not None
        scram = ScramClient(user, password)
        client_first = scram.start()
        await self._send(
            {"type": "start_scram", "user": user, "client_first": client_first}
        )
        challenge = await self._receive()
        if challenge["type"] == "error":
            raise SpydAuthenticationError(
                challenge.get("message", "authentication failed")
            )
        if challenge["type"] != "scram_challenge":
            raise SpydProtocolError(
                f"unexpected response to start_scram: {challenge['type']}"
            )
        server_first = challenge["server_first"]
        client_final, proof = scram.finish(server_first)
        await self._send(
            {"type": "scram_proof", "proof": proof, "client_final": client_final}
        )
        done = await self._receive()
        if done["type"] == "error":
            raise SpydAuthenticationError(done.get("message", "authentication failed"))
        if done["type"] != "scram_authenticated":
            raise SpydProtocolError(
                f"unexpected response to scram_proof: {done['type']}"
            )
        scram.verify(done.get("server_final", ""))

    def _abort_now(self) -> None:
        self._closed = True
        writer = self._writer
        self._writer = None
        self._reader = None
        if writer is not None:
            transport = getattr(writer, "transport", None)
            if transport is not None:
                transport.abort()
            else:
                writer.close()

    async def close(self) -> None:
        """Close the connection cleanly. Idempotent."""
        self._closed = True
        writer, self._writer, self._reader = self._writer, None, None
        if writer is not None:
            writer.close()
            try:
                await asyncio.wait_for(writer.wait_closed(), timeout=1.0)
            except (OSError, TimeoutError, asyncio.TimeoutError):
                transport = getattr(writer, "transport", None)
                if transport is not None:
                    transport.abort()
            except asyncio.CancelledError:
                transport = getattr(writer, "transport", None)
                if transport is not None:
                    transport.abort()
                raise

    @property
    def closed(self) -> bool:
        return self._closed or self._writer is None or self._reader is None

    async def __aenter__(self) -> "AsyncClient":
        return self

    async def __aexit__(self, *exc_info: Any) -> None:
        await self.close()

    # -- requests ----------------------------------------------------------

    async def execute(
        self,
        sql: str,
        parameters: Optional[Sequence[Any]] = None,
        *,
        timeout: Optional[float] = None,
    ) -> Result:
        """Run one SpydQL statement asynchronously over ``SPD2``."""
        if not isinstance(sql, str) or not sql.strip():
            raise ValueError("a statement cannot be empty")
        params = list(parameters) if parameters else []
        async with self._lock:
            return await self._execute_locked(sql, params, timeout)

    async def _execute_locked(
        self,
        sql: str,
        parameters: list[Any],
        timeout: Optional[float],
    ) -> Result:
        self._ensure_open()
        query_id = self._allocate_id()
        await self._send(
            {
                "type": "query",
                "id": query_id,
                "sql": sql,
                "parameters": parameters,
            },
            timeout=timeout,
        )
        while True:
            response = await self._receive(timeout=timeout)
            kind = response["type"]
            if kind == "result":
                if response["id"] != query_id:
                    raise SpydProtocolError(
                        "the server answered a different query identifier"
                    )
                return build_result(response)
            if kind == "error":
                identifier = response.get("id")
                if identifier is None:
                    raise SpydProtocolError(
                        "the server could not decode the request: "
                        + response.get("message", "unknown error")
                    )
                if identifier != query_id:
                    raise SpydProtocolError(
                        "the server reported an error for another query"
                    )
                raise classify_error(response["message"], query_id)
            if kind in ("pong", "cancelled"):
                continue
            raise SpydProtocolError(f"unexpected response `{kind}`")

    async def prepare(self, sql: str) -> PreparedStatement:
        """Analyze and cache a SpydQL statement on the server."""
        if not isinstance(sql, str) or not sql.strip():
            raise ValueError("a statement cannot be empty")
        async with self._lock:
            self._ensure_open()
            return await self._prepare_locked(sql)

    async def _prepare_locked(self, sql: str) -> PreparedStatement:
        query_id = self._allocate_id()
        await self._send({"type": "prepare_statement", "id": query_id, "sql": sql})
        response = await self._receive()
        if response["type"] == "error":
            raise classify_error(response.get("message", "prepare failed"), query_id)
        if response["type"] != "statement_prepared" or response.get("id") != query_id:
            raise SpydProtocolError(
                f"unexpected response to prepare_statement: {response['type']}"
            )
        columns = tuple(
            Column(
                name=column["name"],
                data_type=column.get("data_type", ""),
                type=parse_type(column.get("data_type", "")),
            )
            for column in response.get("columns", [])
        )
        return PreparedStatement(
            id=int(response["statement_id"]),
            read_only=bool(response["read_only"]),
            columns=columns,
            sql=sql,
        )

    async def _execute_prepared_once_locked(
        self, statement_id: int, params: list[Any], timeout: Optional[float]
    ) -> tuple[Optional[Result], Optional[str], Optional[str], int]:
        query_id = self._allocate_id()
        await self._send(
            {
                "type": "execute_prepared",
                "id": query_id,
                "statement_id": statement_id,
                "parameters": params,
            },
            timeout=timeout,
        )
        while True:
            response = await self._receive(timeout=timeout)
            kind = response["type"]
            if kind == "result":
                if response["id"] != query_id:
                    raise SpydProtocolError(
                        "the server answered a different query identifier"
                    )
                return build_result(response), None, None, query_id
            if kind == "error":
                identifier = response.get("id")
                if identifier is None:
                    raise SpydProtocolError(
                        "the server could not decode the request: "
                        + response.get("message", "unknown error")
                    )
                return None, response.get("code"), response["message"], query_id
            if kind in ("pong", "cancelled"):
                continue
            raise SpydProtocolError(f"unexpected response `{kind}`")

    async def execute_prepared(
        self,
        statement: PreparedStatement | int,
        parameters: Optional[Sequence[Any]] = None,
        *,
        timeout: Optional[float] = None,
    ) -> Result:
        """Execute a prepared statement over ``SPD2``, re-preparing once on DDL expiry."""
        is_handle = isinstance(statement, PreparedStatement)
        statement_id = statement.id if is_handle else int(statement)
        params = list(parameters) if parameters else []
        async with self._lock:
            self._ensure_open()
            result, code, msg, query_id = await self._execute_prepared_once_locked(
                statement_id, params, timeout
            )
            if result is not None:
                return result
            if is_handle and is_prepared_expired(code, msg):
                refreshed = await self._prepare_locked(statement.sql)
                statement.id = refreshed.id
                statement.read_only = refreshed.read_only
                statement.columns = refreshed.columns
                result, _code, msg, query_id = await self._execute_prepared_once_locked(
                    statement.id, params, timeout
                )
                if result is not None:
                    return result
            raise classify_error(msg or "prepared execution failed", query_id)

    async def close_prepared(self, statement: PreparedStatement | int) -> bool:
        """Release a prepared statement handle on the server."""
        statement_id = statement.id if isinstance(statement, PreparedStatement) else int(statement)
        async with self._lock:
            self._ensure_open()
            query_id = self._allocate_id()
            await self._send(
                {
                    "type": "close_prepared",
                    "id": query_id,
                    "statement_id": statement_id,
                }
            )
            response = await self._receive()
            if response["type"] == "error":
                raise classify_error(
                    response.get("message", "close_prepared failed"), query_id
                )
            if response["type"] != "statement_closed" or response.get("id") != query_id:
                raise SpydProtocolError("unexpected response to close_prepared")
            return bool(response["closed"])

    async def use_database(self, database: str) -> str:
        """Select the active database on this connection."""
        async with self._lock:
            self._ensure_open()
            query_id = self._allocate_id()
            await self._send({"type": "use_database", "id": query_id, "database": database})
            response = await self._receive()
            if response["type"] == "error":
                raise classify_error(
                    response.get("message", "use_database failed"), query_id
                )
            if response["type"] != "database_selected" or response.get("id") != query_id:
                raise SpydProtocolError("unexpected response to use_database")
            return str(response["database"])

    async def begin(self) -> None:
        """Start an interactive transaction on this connection."""
        await self._tx_op("begin_transaction", "begun")

    async def commit(self) -> None:
        """Commit the active transaction on this connection."""
        await self._tx_op("commit_transaction", "committed")

    async def rollback(self) -> None:
        """Roll back the active transaction on this connection."""
        await self._tx_op("rollback_transaction", "rolled_back")

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[None]:
        """Run an async block in a transaction, committing or rolling back automatically."""
        await self.begin()
        try:
            yield
        except BaseException:
            try:
                await self.rollback()
            except Exception:
                self._abort_now()
            raise
        else:
            await self.commit()

    async def _tx_op(self, req_type: str, expected_state: str) -> None:
        async with self._lock:
            self._ensure_open()
            query_id = self._allocate_id()
            await self._send({"type": req_type, "id": query_id})
            response = await self._receive()
            if response["type"] == "error":
                raise classify_error(
                    response.get("message", f"{req_type} failed"), query_id
                )
            if (
                response["type"] != "transaction_state"
                or response.get("id") != query_id
                or response.get("state") != expected_state
            ):
                raise SpydProtocolError(
                    f"unexpected transaction response: {response['type']}"
                )

    async def ping(self) -> None:
        """Check that the connection is alive."""
        async with self._lock:
            self._ensure_open()
            await self._send({"type": "ping"})
            response = await self._receive()
            if response["type"] != "pong":
                raise SpydProtocolError(
                    f"unexpected response to ping: {response['type']}"
                )

    async def cancel(self, query_id: int) -> bool:
        """Ask the server to stop the query with ``query_id``."""
        async with self._lock:
            self._ensure_open()
            await self._send({"type": "cancel", "id": int(query_id)})
            response = await self._receive()
            if response["type"] != "cancelled" or response["id"] != int(query_id):
                raise SpydProtocolError("unexpected response to cancel")
            return bool(response["found"])

    @property
    def last_query_id(self) -> int:
        return self._next_id

    # -- internals ---------------------------------------------------------

    def _allocate_id(self) -> int:
        self._next_id = self._next_id % (2**64 - 1) + 1
        return self._next_id

    def _ensure_open(self) -> None:
        if self._closed or self._writer is None or self._reader is None:
            raise SpydConnectionError("the connection is closed")

    async def _send(
        self, message: dict[str, Any], *, timeout: Optional[float] = None
    ) -> None:
        self._ensure_open()
        assert self._writer is not None
        frame = encode_request_frame(self._writer_codec, message)
        effective_timeout = self.options.timeout if timeout is None else timeout
        try:
            self._writer.write(frame)
            await _wait_timeout(
                self._writer.drain(),
                effective_timeout,
                "the server did not accept a frame in time",
            )
        except BaseException as error:
            self._abort_now()
            if isinstance(error, (SpydTimeoutError, asyncio.CancelledError)):
                raise
            if isinstance(error, OSError):
                raise SpydConnectionError(
                    f"the connection failed while writing: {error}"
                ) from error
            raise

    async def _receive(self, *, timeout: Optional[float] = None) -> dict[str, Any]:
        self._ensure_open()
        assert self._reader is not None
        effective_timeout = self.options.timeout if timeout is None else timeout
        maximum = self.options.max_frame_bytes
        try:
            header = await _wait_timeout(
                self._reader.readexactly(HEADER_BYTES),
                effective_timeout,
                "the server did not answer within the socket timeout",
            )
            magic = header[:4]
            if magic != MAGIC and magic != MAGIC_V2:
                raise SpydProtocolError(
                    "the frame does not begin with the SpydWire magic: " + magic.hex()
                )
            length = struct.unpack_from(">I", header, 4)[0]
            if length > maximum:
                raise SpydProtocolError(
                    f"a frame of {length} bytes exceeds the {maximum}-byte bound"
                )
            body = await _wait_timeout(
                self._reader.readexactly(length),
                effective_timeout,
                "the server did not answer within the socket timeout",
            )
            is_binary, checked = decode_frame_versioned(header, body, maximum)
            if is_binary:
                return decode_binary_response(checked)
            return loads(bytes(checked))
        except BaseException as error:
            self._abort_now()
            if isinstance(
                error, (SpydTimeoutError, SpydProtocolError, asyncio.CancelledError)
            ):
                raise
            if isinstance(error, asyncio.IncompleteReadError):
                raise SpydProtocolError(
                    "the connection closed in the middle of a frame"
                ) from error
            if isinstance(error, OSError):
                raise SpydProtocolError(
                    f"the connection failed while reading: {error}"
                ) from error
            raise


class AsyncPool:
    """A bounded, lazy, semaphore-gated asyncio pool of authenticated clients."""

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
        self._idle: list[AsyncClient] = []
        self._semaphore = (
            asyncio.Semaphore(max_size) if max_size is not None and max_size > 0 else None
        )
        self._open_count = 0
        self._closed = False

    @asynccontextmanager
    async def checkout(self) -> AsyncIterator[AsyncClient]:
        if self._closed:
            raise SpydConnectionError("the pool is closed")
        if self._semaphore is not None:
            await _wait_timeout(
                self._semaphore.acquire(),
                self.checkout_timeout,
                "no pooled connection became available",
            )
        client: Optional[AsyncClient] = None
        broken = False
        try:
            client = await self._acquire()
            try:
                yield client
            except (
                SpydConnectionError,
                SpydProtocolError,
                SpydTimeoutError,
                asyncio.CancelledError,
            ):
                broken = True
                raise
        finally:
            if client is not None:
                await self._release(client, broken)
            if self._semaphore is not None:
                self._semaphore.release()

    async def _acquire(self) -> AsyncClient:
        while True:
            if self._closed:
                raise SpydConnectionError("the pool is closed")
            if self._idle:
                client = self._idle.pop()
                if client.closed:
                    self._open_count = max(0, self._open_count - 1)
                    continue
                if not self.validate_on_checkout:
                    return client
                try:
                    await client.ping()
                    return client
                except (SpydConnectionError, SpydProtocolError, SpydTimeoutError):
                    client._abort_now()
                    self._open_count = max(0, self._open_count - 1)
                    continue

            client = AsyncClient(self.options)
            await client._connect()
            self._open_count += 1
            return client

    async def _release(self, client: AsyncClient, broken: bool) -> None:
        if (
            self._closed
            or broken
            or client.closed
            or len(self._idle) >= self.max_idle
        ):
            self._open_count = max(0, self._open_count - 1)
            client._abort_now()
        else:
            self._idle.append(client)

    async def execute(
        self,
        sql: str,
        parameters: Optional[Sequence[Any]] = None,
        *,
        timeout: Optional[float] = None,
    ) -> Result:
        async with self.checkout() as client:
            return await client.execute(sql, parameters, timeout=timeout)

    async def prepare(self, sql: str) -> PreparedStatement:
        async with self.checkout() as client:
            return await client.prepare(sql)

    async def execute_prepared(
        self,
        statement: PreparedStatement | int,
        parameters: Optional[Sequence[Any]] = None,
        *,
        timeout: Optional[float] = None,
    ) -> Result:
        async with self.checkout() as client:
            return await client.execute_prepared(statement, parameters, timeout=timeout)

    async def close_prepared(self, statement: PreparedStatement | int) -> bool:
        async with self.checkout() as client:
            return await client.close_prepared(statement)

    async def ping(self) -> None:
        async with self.checkout() as client:
            await client.ping()

    async def close(self) -> None:
        self._closed = True
        idle, self._idle = self._idle, []
        self._open_count = max(0, self._open_count - len(idle))
        for client in idle:
            await client.close()

    async def __aenter__(self) -> "AsyncPool":
        return self

    async def __aexit__(self, *exc_info: Any) -> None:
        await self.close()

    def __repr__(self) -> str:
        return f"AsyncPool(idle={len(self._idle)}, open={self._open_count})"


__all__ = ["AsyncClient", "AsyncPool"]
