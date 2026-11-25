"""Offline unit tests for native asyncio SpydWire client, pool, and async ORM."""

from __future__ import annotations

import asyncio
import struct
import unittest

from spyddb import AsyncClient, AsyncDatabase, AsyncPool, SpydProtocolError
from spyddb.binary import (
    BinaryWriter,
    REQ_AUTHENTICATE,
    REQ_BEGIN_TRANSACTION,
    REQ_CLOSE_PREPARED,
    REQ_COMMIT_TRANSACTION,
    REQ_EXECUTE_PREPARED,
    REQ_PING,
    REQ_PREPARE_STATEMENT,
    REQ_QUERY,
    REQ_ROLLBACK_TRANSACTION,
    _Reader,
)
from spyddb.orm import Bool, Model, String, UInt64
from spyddb.protocol import HEADER_BYTES, MAGIC_V2, crc32c, dumps


def _pack_spd1_response(payload: dict) -> bytes:
    body = dumps(payload)
    return b"SPD1" + struct.pack(">II", len(body), crc32c(body)) + body


def _decode_binary_request(body: bytes) -> dict:
    r = _Reader(body)
    op = r.u8()
    if op == REQ_AUTHENTICATE:
        return {"type": "authenticate", "token": r.str()}
    if op == REQ_PING:
        return {"type": "ping"}
    if op == REQ_QUERY:
        qid = r.u64()
        sql = r.str()
        count = r.read_count(1)
        params = [r.value(0) for _ in range(count)]
        return {"type": "query", "id": qid, "sql": sql, "parameters": params}
    if op == REQ_PREPARE_STATEMENT:
        return {"type": "prepare_statement", "id": r.u64(), "sql": r.str()}
    if op == REQ_EXECUTE_PREPARED:
        qid = r.u64()
        sid = r.u64()
        count = r.read_count(1)
        params = [r.value(0) for _ in range(count)]
        return {"type": "execute_prepared", "id": qid, "statement_id": sid, "parameters": params}
    if op == REQ_CLOSE_PREPARED:
        return {"type": "close_prepared", "id": r.u64(), "statement_id": r.u64()}
    if op == REQ_BEGIN_TRANSACTION:
        return {"type": "begin_transaction", "id": r.u64()}
    if op == REQ_COMMIT_TRANSACTION:
        return {"type": "commit_transaction", "id": r.u64()}
    if op == REQ_ROLLBACK_TRANSACTION:
        return {"type": "rollback_transaction", "id": r.u64()}
    raise AssertionError(f"unexpected request opcode 0x{op:02x}")


class MockSpd2Server:
    """Minimal in-process asyncio SpydWire server over SPD2."""

    def __init__(self) -> None:
        self.active_conns = 0
        self.max_concurrent = 0
        self.total_conns = 0
        self.prepared_version = 1
        self.tx_log: list[str] = []
        self._server: asyncio.AbstractServer | None = None
        self.port = 0

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        sock = self._server.sockets[0]
        self.port = sock.getsockname()[1]

    async def close(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()

    async def _handle(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        self.total_conns += 1
        self.active_conns += 1
        if self.active_conns > self.max_concurrent:
            self.max_concurrent = self.active_conns
        try:
            while True:
                try:
                    header = await reader.readexactly(HEADER_BYTES)
                except asyncio.IncompleteReadError:
                    break
                magic = header[:4]
                if magic != MAGIC_V2:
                    break
                length, expected_crc = struct.unpack_from(">II", header, 4)
                body = await reader.readexactly(length)
                assert crc32c(body) == expected_crc
                req = _decode_binary_request(body)
                rtype = req["type"]
                if rtype == "authenticate":
                    resp = {"type": "authenticated", "user": "app"}
                elif rtype == "ping":
                    resp = {"type": "pong"}
                elif rtype == "begin_transaction":
                    self.tx_log.append("begin")
                    resp = {"type": "transaction_state", "id": req["id"], "state": "begun"}
                elif rtype == "commit_transaction":
                    self.tx_log.append("commit")
                    resp = {"type": "transaction_state", "id": req["id"], "state": "committed"}
                elif rtype == "rollback_transaction":
                    self.tx_log.append("rollback")
                    resp = {"type": "transaction_state", "id": req["id"], "state": "rolled_back"}
                elif rtype == "prepare_statement":
                    self.prepared_version += 1
                    resp = {
                        "type": "statement_prepared",
                        "id": req["id"],
                        "statement_id": self.prepared_version,
                        "read_only": True,
                        "columns": [{"name": "n", "data_type": "U64"}],
                    }
                elif rtype == "execute_prepared":
                    if req["statement_id"] == 2:
                        resp = {
                            "type": "error",
                            "id": req["id"],
                            "code": "statement_expired",
                            "message": "prepared statement has expired",
                        }
                    else:
                        params = req.get("parameters", [])
                        val = params[0] if params else 7
                        resp = {
                            "type": "result",
                            "id": req["id"],
                            "columns": [{"name": "n", "data_type": "U64"}],
                            "rows": [[{"U64": val}]],
                            "affected": 0,
                        }
                elif rtype == "close_prepared":
                    resp = {"type": "statement_closed", "id": req["id"], "closed": True}
                elif rtype == "query":
                    sql = req["sql"]
                    if "corrupt_magic" in sql:
                        writer.write(b"BAD!" + struct.pack(">II", 2, 0) + b"{}")
                        await writer.drain()
                        continue
                    params = req.get("parameters", [])
                    if "returning" in sql or "| insert" in sql:
                        resp = {
                            "type": "result",
                            "id": req["id"],
                            "columns": [],
                            "rows": [[{"U64": 10}, {"String": "ada@example.test"}, {"Bool": True}]],
                            "affected": 1,
                        }
                    else:
                        await asyncio.sleep(0.01)
                        params = req.get("parameters", [])
                        val = params[0] if params else 1
                        resp = {
                            "type": "result",
                            "id": req["id"],
                            "columns": [{"name": "v", "data_type": "U64"}],
                            "rows": [[{"U64": val}]],
                            "affected": 0,
                        }
                else:
                    resp = {"type": "error", "id": req.get("id"), "message": "unsupported"}
                writer.write(_pack_spd1_response(resp))
                await writer.drain()
        finally:
            self.active_conns -= 1
            writer.close()


class AsyncMockUser(Model):
    __collection__ = "async_mock_users"
    id = UInt64(primary=True, auto_increment=True)
    email = String(160, nullable=False)
    active = Bool(default=True)


class AsyncDriverUnitTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.server = MockSpd2Server()
        await self.server.start()
        self.dsn = f"spydwire://127.0.0.1:{self.server.port}?token=secret"

    async def asyncTearDown(self) -> None:
        await self.server.close()

    async def test_async_client_connect_await_and_context_manager(self) -> None:
        _ = BinaryWriter()
        client = await AsyncClient.connect(self.dsn)
        try:
            await client.ping()
            res = await client.execute("items | where id == $1", [42])
            self.assertEqual(res.scalar(), 42)
        finally:
            await client.close()

        async with AsyncClient.connect(self.dsn) as ctx_client:
            stmt = await ctx_client.prepare("items | where id == $1")
            self.assertEqual(stmt.id, 2)
            # Mock forces `statement_expired` once on stmt id=2; verifies transparent re-prepare!
            res = await ctx_client.execute_prepared(stmt, [99])
            self.assertEqual(stmt.id, 3)
            self.assertEqual(res.scalar(), 99)
            self.assertTrue(await ctx_client.close_prepared(stmt))

    async def test_async_pool_semaphore_bounds_and_discards_corrupt_socket(self) -> None:
        async with AsyncPool(self.dsn, max_idle=2, max_size=2) as pool:
            results = await asyncio.gather(
                *[pool.execute("items | take $1", [i]) for i in range(6)]
            )
            self.assertEqual([r.scalar() for r in results], [0, 1, 2, 3, 4, 5])
            self.assertLessEqual(self.server.max_concurrent, 2)
            self.assertLessEqual(pool._open_count, 2)

            # Corrupt frame closes connection cleanly without poisoning pool
            with self.assertRaises(SpydProtocolError):
                await pool.execute("corrupt_magic")
            self.assertEqual(pool._open_count, len(pool._idle))

    async def test_async_database_crud_query_and_transaction(self) -> None:
        async with AsyncDatabase.connect(self.dsn, models=[AsyncMockUser], max_idle=4, pool_size=4) as db:
            user = await db.create(AsyncMockUser, email="ada@example.test", active=True)
            self.assertEqual(user.id, 10)
            self.assertEqual(user.email, "ada@example.test")

            async with db.transaction():
                await db.execute("ping_in_tx | where id == $1", [1])
            with self.assertRaises(RuntimeError):
                async with db.transaction():
                    await db.execute("fail_in_tx | where id == $1", [2])
                    raise RuntimeError("boom")
            self.assertEqual(
                self.server.tx_log, ["begin", "commit", "begin", "rollback"]
            )

            q_sql, q_params = db.query(AsyncMockUser).where(AsyncMockUser.id == 10).limit(5)._sync._build_read()
            self.assertIn("`async_mock_users`", q_sql)
            self.assertEqual(q_params, [10])
