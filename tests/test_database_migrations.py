import asyncio
import importlib
import os
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

import database
from database import DatabaseManager


class _Cursor:
    def __init__(self, row=None, rows=None):
        self.row = row
        self.rows = rows or []

    async def fetchone(self):
        return self.row

    async def fetchall(self):
        return self.rows


class _MigrationDatabase:
    def __init__(self, stored_version):
        self.stored_version = stored_version
        self.executed = []
        self.commit = AsyncMock()

    async def execute(self, sql, params=()):
        self.executed.append((sql, params))
        normalized = " ".join(sql.split()).upper()
        if normalized.startswith("SELECT VALUE FROM APP_STATE"):
            return _Cursor({"value": self.stored_version})
        if normalized.startswith("PRAGMA TABLE_INFO"):
            return _Cursor(rows=[{"name": "remote_filename"}])
        return _Cursor()


class DatabasePathConfigurationTests(unittest.TestCase):
    def test_database_path_uses_shared_environment_override(self):
        configured_path = "/tmp/tg2ya-custom.sqlite3"
        previous_path = database.DB_FILE
        with patch.dict(os.environ, {"TG2YA_DB_PATH": configured_path}):
            importlib.reload(database)
            self.assertEqual(database.DB_FILE, configured_path)
        with patch.dict(os.environ, {"TG2YA_DB_PATH": "state/custom.sqlite3"}):
            importlib.reload(database)
            expected = Path(database.__file__).resolve().parent / "state/custom.sqlite3"
            self.assertEqual(Path(database.DB_FILE), expected)
        with patch.dict(os.environ, {"TG2YA_DB_PATH": previous_path}):
            importlib.reload(database)


class DatabaseInitializationRecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def test_failed_initialization_closes_and_discards_partial_connection(self):
        class BrokenConnection:
            row_factory = None
            execute = AsyncMock()
            executescript = AsyncMock(side_effect=RuntimeError("schema write failed"))
            commit = AsyncMock()
            close = AsyncMock()

        connection = BrokenConnection()
        manager = DatabaseManager()
        manager._db = None

        with patch.object(DatabaseManager, "_lock", asyncio.Lock()):
            with patch("database.aiosqlite.connect", new=AsyncMock(return_value=connection)):
                with self.assertRaisesRegex(RuntimeError, "schema write failed"):
                    await manager.init()

        self.assertIsNone(manager._db)
        connection.close.assert_awaited_once()

    async def test_get_db_retries_initialization_of_existing_manager(self):
        manager = DatabaseManager()
        manager.init = AsyncMock()
        with patch.object(database, "_db_manager", manager):
            with patch.object(database, "_db_initialized", False):
                with patch.object(database, "_db_lock", asyncio.Lock()):
                    result = await database.get_db()

        self.assertIs(result, manager)
        manager.init.assert_awaited_once()


class DatabaseSchemaMigrationTests(unittest.IsolatedAsyncioTestCase):
    async def test_invalid_schema_markers_fall_back_to_oldest_supported_version(self):
        for marker in ('null', '"5"', '[]', '{}', 'true', '0'):
            with self.subTest(marker=marker):
                manager = DatabaseManager()
                fake_db = _MigrationDatabase(marker)
                manager._db = fake_db

                await manager._migrate_schema()

                statements = [sql.upper() for sql, _ in fake_db.executed]
                self.assertTrue(any("IDX_FILES_STATE_SELECTED" in sql for sql in statements))
                self.assertTrue(any("SCHEMA_VERSION" in sql for sql in statements))
                self.assertEqual(fake_db.commit.await_count, 3)

    async def test_valid_current_schema_marker_skips_migration(self):
        manager = DatabaseManager()
        fake_db = _MigrationDatabase("6")
        manager._db = fake_db

        await manager._migrate_schema()

        self.assertEqual(len(fake_db.executed), 1)
        fake_db.commit.assert_not_awaited()


if __name__ == "__main__":
    unittest.main()
