import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

import db_backup


class DatabaseBackupTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_dir.name)
        self.database = self.root / "backup.db"
        self.backup_dir = self.root / "db_backups"
        self.connection = sqlite3.connect(self.database)
        self.connection.execute("PRAGMA journal_mode=WAL")
        self.connection.executescript("""
            CREATE TABLE files (id INTEGER PRIMARY KEY, name TEXT);
            CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT);
            CREATE TABLE app_state (key TEXT PRIMARY KEY, value TEXT);
            INSERT INTO files (name) VALUES ('first');
        """)
        self.connection.commit()

    def tearDown(self):
        self.connection.close()
        self.temp_dir.cleanup()

    def _create(self):
        return db_backup.create_database_backup(
            self.database,
            self.backup_dir,
            "test-token",
            "/tg_backup/database_backups",
            keep_count=3,
        )

    def test_source_connection_closes_if_destination_open_fails(self):
        source = Mock()
        with (
            patch.object(
                db_backup.sqlite3, "connect",
                side_effect=[source, sqlite3.OperationalError("cannot open destination")],
            ),
            self.assertRaisesRegex(sqlite3.OperationalError, "cannot open destination"),
        ):
            db_backup._make_snapshot(self.database, self.root / "snapshot.sqlite3")
        source.close.assert_called_once_with()

    def test_backup_api_captures_committed_wal_data_and_reuses_same_hash(self):
        with (
            patch.object(db_backup, "_upload_snapshot", new=AsyncMock()) as upload,
            patch.object(db_backup, "_prune_remote") as prune_remote,
            patch.object(db_backup, "_prune_local") as prune_local,
        ):
            first = self._create()
            self.assertTrue(first["created"])
            self.assertTrue(Path(first["local_path"]).is_file())

            snapshot = sqlite3.connect(first["local_path"])
            try:
                rows = snapshot.execute("SELECT name FROM files").fetchall()
                self.assertEqual(rows, [("first",)])
                self.assertEqual(snapshot.execute("PRAGMA integrity_check").fetchone()[0], "ok")
            finally:
                snapshot.close()

            second = self._create()
            self.assertFalse(second["created"])
            self.assertEqual(first["sha256"], second["sha256"])
            self.assertEqual(first["local_path"], second["local_path"])
            self.assertEqual(upload.await_count, 2)
            self.assertEqual(prune_remote.call_count, 2)
            self.assertEqual(prune_local.call_count, 2)

    def test_new_committed_data_creates_a_new_snapshot(self):
        with (
            patch.object(db_backup, "_upload_snapshot", new=AsyncMock()),
            patch.object(db_backup, "_prune_remote"),
            patch.object(db_backup, "_prune_local"),
        ):
            first = self._create()
            self.connection.execute("INSERT INTO files (name) VALUES ('second')")
            self.connection.commit()
            second = self._create()

        self.assertTrue(first["created"])
        self.assertTrue(second["created"])
        self.assertNotEqual(first["sha256"], second["sha256"])
        self.assertNotEqual(first["local_path"], second["local_path"])

    def test_progress_callback_reports_backup_stages(self):
        stages = []
        with (
            patch.object(db_backup, "_upload_snapshot", new=AsyncMock()),
            patch.object(db_backup, "_prune_remote"),
            patch.object(db_backup, "_prune_local"),
        ):
            db_backup.create_database_backup(
                self.database,
                self.backup_dir,
                "test-token",
                "/tg_backup/database_backups",
                keep_count=3,
                progress_callback=lambda stage, message: stages.append(stage),
            )
        self.assertEqual(stages, ["snapshot", "upload", "cleanup"])

    def test_failed_yandex_upload_keeps_local_copy_and_does_not_prune(self):
        with (
            patch.object(
                db_backup, "_upload_snapshot",
                new=AsyncMock(side_effect=RuntimeError("network unavailable")),
            ),
            patch.object(db_backup, "_prune_remote") as prune_remote,
            patch.object(db_backup, "_prune_local") as prune_local,
        ):
            with self.assertRaisesRegex(RuntimeError, "Локальная копия сохранена"):
                self._create()

        self.assertEqual(len(list(self.backup_dir.glob("db_*.sqlite3"))), 1)
        prune_remote.assert_not_called()
        prune_local.assert_not_called()

    def test_local_backup_count_includes_only_valid_snapshots(self):
        self.backup_dir.mkdir()
        valid_name = "db_20261207T120000Z_" + "a" * 64 + ".sqlite3"
        (self.backup_dir / valid_name).write_bytes(b"snapshot")
        (self.backup_dir / "unrelated.sqlite3").write_bytes(b"other")
        (self.backup_dir / ".db_backup_temp.tmp").write_bytes(b"temporary")

        self.assertEqual(db_backup.local_backup_count(self.backup_dir), 1)
        self.assertEqual(db_backup.local_backup_count(self.root / "missing"), 0)

    def test_cleanup_removes_only_abandoned_backup_temp_files(self):
        self.backup_dir.mkdir()
        stale = self.backup_dir / ".db_backup_abandoned.tmp"
        unrelated = self.backup_dir / "other.tmp"
        valid = self.backup_dir / (
            "db_20261207T120000Z_" + "a" * 64 + ".sqlite3"
        )
        stale.write_bytes(b"partial")
        unrelated.write_bytes(b"keep")
        valid.write_bytes(b"snapshot")

        removed = db_backup.cleanup_stale_temporary_backups(self.backup_dir)

        self.assertEqual(removed, 1)
        self.assertFalse(stale.exists())
        self.assertTrue(unrelated.exists())
        self.assertTrue(valid.exists())

    def test_invalid_retention_is_rejected(self):
        with self.assertRaises(ValueError):
            db_backup.create_database_backup(
                self.database, self.backup_dir, "test-token",
                "/tg_backup/database_backups", keep_count=0
            )


if __name__ == "__main__":
    unittest.main()
