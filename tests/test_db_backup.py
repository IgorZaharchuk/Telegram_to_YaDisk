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

    def test_corrupted_matching_snapshot_is_not_reused(self):
        with (
            patch.object(db_backup, "_upload_snapshot", new=AsyncMock()),
            patch.object(db_backup, "_prune_remote"),
            patch.object(db_backup, "_prune_local"),
        ):
            first = self._create()

        old_path = Path(first["local_path"])
        old_path.write_bytes(b"corrupted snapshot")

        with (
            patch.object(db_backup, "_upload_snapshot", new=AsyncMock()),
            patch.object(db_backup, "_prune_remote"),
            patch.object(db_backup, "_prune_local"),
        ):
            second = self._create()

        self.assertTrue(second["created"])
        self.assertNotEqual(second["local_path"], str(old_path))
        self.assertTrue(Path(second["local_path"]).is_file())
        self.assertEqual(db_backup._sha256(Path(second["local_path"])), second["sha256"])

    def test_reused_snapshot_is_renamed_newest_before_local_pruning(self):
        with (
            patch.object(db_backup, "_upload_snapshot", new=AsyncMock()),
            patch.object(db_backup, "_prune_remote"),
            patch.object(db_backup, "_prune_local"),
        ):
            first = self._create()

        old_snapshot = Path(first["local_path"])
        old_name = "db_20000101T000000Z_" + first["sha256"] + ".sqlite3"
        old_path = self.backup_dir / old_name
        old_snapshot.rename(old_path)

        for stamp, letter in (
            ("20261208T100000Z", "a"),
            ("20261208T110000Z", "b"),
            ("20261208T120000Z", "c"),
        ):
            (self.backup_dir / f"db_{stamp}_{letter * 64}.sqlite3").write_bytes(b"older")

        with (
            patch.object(db_backup, "_upload_snapshot", new=AsyncMock()),
            patch.object(db_backup, "_prune_remote"),
        ):
            second = self._create()

        self.assertFalse(second["created"])
        self.assertNotEqual(second["local_path"], str(old_path))
        self.assertTrue(Path(second["local_path"]).is_file())
        self.assertEqual(second["sha256"], first["sha256"])
        self.assertEqual(db_backup.local_backup_count(self.backup_dir), 3)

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


    def test_local_pruning_keeps_newest_valid_snapshots_only(self):
        self.backup_dir.mkdir()
        names = [
            "db_20261207T100000Z_" + "a" * 64 + ".sqlite3",
            "db_20261207T110000Z_" + "b" * 64 + ".sqlite3",
            "db_20261207T120000Z_" + "c" * 64 + ".sqlite3",
        ]
        for name in names:
            (self.backup_dir / name).write_bytes(b"snapshot")
        unrelated = self.backup_dir / "db_invalid.sqlite3"
        unrelated.write_bytes(b"keep")

        db_backup._prune_local(self.backup_dir, 2)

        self.assertFalse((self.backup_dir / names[0]).exists())
        self.assertTrue((self.backup_dir / names[1]).exists())
        self.assertTrue((self.backup_dir / names[2]).exists())
        self.assertTrue(unrelated.exists())

    def test_local_pruning_unlinks_matching_symlink_without_touching_target(self):
        self.backup_dir.mkdir()
        target = self.root / "outside.sqlite3"
        target.write_bytes(b"outside")
        link = self.backup_dir / (
            "db_20261207T100000Z_" + "a" * 64 + ".sqlite3"
        )
        link.symlink_to(target)
        newer = self.backup_dir / (
            "db_20261207T110000Z_" + "b" * 64 + ".sqlite3"
        )
        newer.write_bytes(b"newer")

        db_backup._prune_local(self.backup_dir, 1)

        self.assertFalse(link.exists())
        self.assertFalse(link.is_symlink())
        self.assertEqual(target.read_bytes(), b"outside")

    def test_remote_pruning_deletes_only_oldest_matching_backups(self):
        names = [
            "db_20261207T100000Z_" + "a" * 64 + ".sqlite3",
            "db_20261207T110000Z_" + "b" * 64 + ".sqlite3",
            "db_20261207T120000Z_" + "c" * 64 + ".sqlite3",
        ]
        items = [
            {"type": "file", "name": name, "path": f"/backups/{name}"}
            for name in names
        ]
        items.extend([
            {"type": "file", "name": "notes.txt", "path": "/backups/notes.txt"},
            {"type": "dir", "name": names[0], "path": f"/backups/folder-{names[0]}"},
        ])
        listing = Mock(status_code=200)
        listing.json.return_value = {"_embedded": {"items": items}}
        deleted = []
        deletion = Mock(status_code=202)

        with (
            patch.object(db_backup.requests, "get", return_value=listing) as get,
            patch.object(
                db_backup.requests, "delete",
                side_effect=lambda *args, **kwargs: deleted.append(kwargs["params"]["path"]) or deletion,
            ),
        ):
            db_backup._prune_remote("token", "/backups", 2)

        get.assert_called_once()
        self.assertEqual(deleted, [f"/backups/{names[0]}"])

    def test_remote_backup_listing_paginates_by_full_page_size(self):
        first_page = [
            {"type": "file", "name": f"notes-{index}.txt", "path": f"/backups/notes-{index}.txt"}
            for index in range(999)
        ]
        first_page.append({
            "type": "file",
            "name": "db_20261207T100000Z_" + "a" * 64 + ".sqlite3",
            "path": "/backups/first.sqlite3",
        })
        second_page = [{
            "type": "file",
            "name": "db_20261207T110000Z_" + "b" * 64 + ".sqlite3",
            "path": "/backups/second.sqlite3",
        }]
        first_response = Mock(status_code=200)
        first_response.json.return_value = {"_embedded": {"items": first_page}}
        second_response = Mock(status_code=200)
        second_response.json.return_value = {"_embedded": {"items": second_page}}

        with patch.object(
            db_backup.requests, "get",
            side_effect=[first_response, second_response],
        ) as get:
            items = db_backup._remote_backup_files("token", "/backups")

        self.assertEqual([item["path"] for item in items], [
            "/backups/first.sqlite3", "/backups/second.sqlite3"
        ])
        self.assertEqual(
            [call.kwargs["params"]["offset"] for call in get.call_args_list],
            [0, 1000],
        )

    def test_remote_listing_failure_prevents_any_pruning_deletes(self):
        failed_listing = Mock(status_code=503)
        failed_listing.raise_for_status.side_effect = db_backup.requests.HTTPError(
            "temporary listing failure"
        )
        with (
            patch.object(db_backup.requests, "get", return_value=failed_listing),
            patch.object(db_backup.requests, "delete") as delete,
            self.assertRaisesRegex(db_backup.requests.HTTPError, "temporary listing failure"),
        ):
            db_backup._prune_remote("token", "/backups", 1)

        delete.assert_not_called()

    def test_remote_pruning_stops_after_delete_failure(self):
        names = [
            "db_20261207T100000Z_" + "a" * 64 + ".sqlite3",
            "db_20261207T110000Z_" + "b" * 64 + ".sqlite3",
            "db_20261207T120000Z_" + "c" * 64 + ".sqlite3",
        ]
        listing = Mock(status_code=200)
        listing.json.return_value = {
            "_embedded": {
                "items": [
                    {"type": "file", "name": name, "path": f"/backups/{name}"}
                    for name in names
                ]
            }
        }
        failed_delete = Mock(status_code=500)
        failed_delete.raise_for_status.side_effect = db_backup.requests.HTTPError("delete failed")

        with (
            patch.object(db_backup.requests, "get", return_value=listing),
            patch.object(db_backup.requests, "delete", return_value=failed_delete) as delete,
            self.assertRaises(db_backup.requests.HTTPError),
        ):
            db_backup._prune_remote("token", "/backups", 1)

        delete.assert_called_once()

    def test_invalid_retention_is_rejected(self):
        with self.assertRaises(ValueError):
            db_backup.create_database_backup(
                self.database, self.backup_dir, "test-token",
                "/tg_backup/database_backups", keep_count=0
            )


if __name__ == "__main__":
    unittest.main()
