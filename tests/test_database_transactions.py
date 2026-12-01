import asyncio
import json
import sqlite3
import unittest
from unittest.mock import AsyncMock

from database import DatabaseManager


class FakeConnection:
    def __init__(self, fail_begin=False, fail_commit=False):
        self.fail_begin = fail_begin
        self.fail_commit = fail_commit
        self.calls = []

    async def execute(self, sql, params=()):
        self.calls.append(sql)
        if sql == "BEGIN IMMEDIATE" and self.fail_begin:
            raise sqlite3.OperationalError("cannot start a transaction within a transaction")
        return None

    async def commit(self):
        self.calls.append("COMMIT")
        if self.fail_commit:
            raise sqlite3.OperationalError("disk I/O error")

    async def rollback(self):
        self.calls.append("ROLLBACK")


class DatabaseTransactionTests(unittest.IsolatedAsyncioTestCase):
    def make_manager(self, connection):
        manager = DatabaseManager.__new__(DatabaseManager)
        manager._write_lock = asyncio.Lock()
        manager.get_connection = AsyncMock(return_value=connection)
        return manager

    async def test_begin_failure_is_not_silently_ignored(self):
        connection = FakeConnection(fail_begin=True)
        manager = self.make_manager(connection)
        operation = AsyncMock()

        with self.assertRaisesRegex(sqlite3.OperationalError, "within a transaction"):
            await manager._with_transaction(operation)

        operation.assert_not_awaited()
        self.assertNotIn("COMMIT", connection.calls)

    async def test_commit_failure_rolls_back_and_propagates(self):
        connection = FakeConnection(fail_commit=True)
        manager = self.make_manager(connection)
        operation = AsyncMock(return_value="written")

        with self.assertRaisesRegex(sqlite3.OperationalError, "disk I/O"):
            await manager._with_transaction(operation)

        operation.assert_awaited_once()
        self.assertIn("ROLLBACK", connection.calls)

    async def test_cancellation_rolls_back_transaction(self):
        connection = FakeConnection()
        manager = self.make_manager(connection)

        async def cancel_operation(_connection):
            raise asyncio.CancelledError()

        with self.assertRaises(asyncio.CancelledError):
            await manager._with_transaction(cancel_operation)

        self.assertIn("ROLLBACK", connection.calls)

    async def test_chat_ids_refresh_after_external_web_panel_change(self):
        class Cursor:
            async def fetchone(self):
                return {"value": json.dumps([101, 202])}

        manager = DatabaseManager.__new__(DatabaseManager)
        manager._loaded = True
        manager._cache = {"chat_ids": [1, 2]}
        manager.execute = AsyncMock(return_value=Cursor())
        manager._save_key = AsyncMock()

        chat_ids = await manager.get_chat_ids()

        self.assertEqual(chat_ids, [101, 202])
        self.assertEqual(manager._cache["chat_ids"], [101, 202])

    async def test_windows_refresh_after_external_web_panel_change(self):
        class Cursor:
            async def fetchone(self):
                return {"value": json.dumps([{"start": "10:00", "end": "18:00"}])}

        manager = DatabaseManager.__new__(DatabaseManager)
        manager._loaded = True
        manager._cache = {"windows": [{"start": "01:00", "end": "02:00"}]}
        manager.execute = AsyncMock(return_value=Cursor())

        windows = await manager.get_windows()

        self.assertEqual(windows, [{"start": "10:00", "end": "18:00"}])
        self.assertEqual(manager._cache["windows"], windows)


if __name__ == "__main__":
    unittest.main()
