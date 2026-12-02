import unittest
from unittest.mock import AsyncMock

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
                self.assertEqual(fake_db.commit.await_count, 2)

    async def test_valid_current_schema_marker_skips_migration(self):
        manager = DatabaseManager()
        fake_db = _MigrationDatabase("5")
        manager._db = fake_db

        await manager._migrate_schema()

        self.assertEqual(len(fake_db.executed), 1)
        fake_db.commit.assert_not_awaited()


if __name__ == "__main__":
    unittest.main()
