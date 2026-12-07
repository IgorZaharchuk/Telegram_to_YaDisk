import json
import os
import sqlite3
import tempfile
import unittest
from unittest.mock import Mock, patch

import psutil
import web.server as web_server
from web.server import PROJECT_DIR, app


class WebSecurityTests(unittest.TestCase):
    def setUp(self):
        self.client = app.test_client()

    def test_cross_origin_mutation_is_rejected(self):
        response = self.client.post(
            "/backup/not-a-real-action",
            headers={"Origin": "https://attacker.example"},
        )
        self.assertEqual(response.status_code, 403)

    def test_mutation_without_origin_or_referer_is_rejected(self):
        response = self.client.post("/backup/not-a-real-action")
        self.assertEqual(response.status_code, 403)

    def test_same_origin_request_passes_origin_guard(self):
        response = self.client.post(
            "/backup/not-a-real-action",
            headers={"Origin": "http://localhost"},
        )
        self.assertEqual(response.status_code, 404)

    def test_add_chat_recovers_from_non_list_chat_ids_setting(self):
        connection = Mock()
        select_cursor = Mock()
        select_cursor.fetchone.return_value = {"value": '{"unexpected": "object"}'}
        connection.execute.side_effect = [Mock(), select_cursor, Mock()]
        with (
            patch.object(web_server, "get_db", return_value=connection),
            patch.object(
                web_server.subprocess,
                "run",
                return_value=Mock(returncode=0, stdout='{"ok": true, "chat_id": 12345}\\n'),
            ),
            patch.object(web_server, "acquire_instance_lock", return_value=42),
            patch.object(web_server, "release_instance_lock") as release_lock,
        ):
            response = self.client.post(
                "/backup/settings/add_chat",
                data={"chat_id": "12345"},
                headers={"Origin": "http://localhost"},
            )
        self.assertEqual(response.status_code, 302)
        insert_call = connection.execute.call_args_list[2]
        self.assertEqual(insert_call.args[1][0], "[12345]")
        connection.commit.assert_called_once_with()
        connection.close.assert_called_once_with()
        release_lock.assert_called_once_with(42)

    def test_select_topic_reselects_uploaded_and_skipped_files_atomically(self):
        with tempfile.NamedTemporaryFile(suffix=".sqlite3") as database_file:
            connection = sqlite3.connect(database_file.name)
            try:
                connection.executescript("""
                    CREATE TABLE topics (
                        chat_id INTEGER NOT NULL,
                        topic_id INTEGER NOT NULL,
                        is_selected INTEGER DEFAULT 0,
                        PRIMARY KEY (chat_id, topic_id)
                    );
                    CREATE TABLE files (
                        chat_id INTEGER NOT NULL,
                        message_id INTEGER NOT NULL,
                        topic_id INTEGER NOT NULL,
                        state INTEGER NOT NULL,
                        md5 TEXT,
                        force_overwrite INTEGER NOT NULL DEFAULT 0,
                        PRIMARY KEY (chat_id, message_id)
                    );
                    CREATE TABLE queue_items (
                        key TEXT PRIMARY KEY,
                        chat_id INTEGER NOT NULL,
                        topic_id INTEGER NOT NULL,
                        status TEXT NOT NULL,
                        attempts INTEGER DEFAULT 0,
                        last_error TEXT,
                        last_attempt_time REAL,
                        updated_at REAL,
                        local_path TEXT DEFAULT '',
                        compressed_path TEXT DEFAULT ''
                    );
                    CREATE TABLE queue_retry (key TEXT PRIMARY KEY);
                    INSERT INTO topics VALUES (123, 7, 0);
                    INSERT INTO files (chat_id, message_id, topic_id, state, md5) VALUES
                        (123, 456, 7, 2, 'uploaded-md5'),
                        (123, 789, 7, 3, 'skipped-md5'),
                        (123, 900, 7, 4, NULL);
                    INSERT INTO queue_items VALUES
                        ('123:456', 123, 7, 'completed', 2, 'old error', 10, 10, '/tmp/partial-1', '/tmp/compressed-1'),
                        ('123:789', 123, 7, 'completed', 3, 'old error', 20, 20, '/tmp/partial-2', '/tmp/compressed-2'),
                        ('123:900', 123, 7, 'failed', 3, 'terminal error', 30, 30, '', '');
                    INSERT INTO queue_retry VALUES ('123:456'), ('123:789');
                """)
                connection.commit()
            finally:
                connection.close()

            with patch.object(web_server, "DB_PATH", database_file.name):
                response = self.client.post(
                    "/backup/topic/123/7/select",
                    headers={"Origin": "http://localhost"},
                )

            self.assertEqual(response.status_code, 302)
            connection = sqlite3.connect(database_file.name)
            try:
                selected = connection.execute(
                    "SELECT is_selected FROM topics WHERE chat_id=123 AND topic_id=7"
                ).fetchone()[0]
                states = connection.execute(
                    "SELECT message_id, state, md5 FROM files ORDER BY message_id"
                ).fetchall()
                queue_items = connection.execute(
                    "SELECT key, status, attempts, last_error, last_attempt_time, "
                    "local_path, compressed_path FROM queue_items ORDER BY key"
                ).fetchall()
                retry_count = connection.execute(
                    "SELECT COUNT(*) FROM queue_retry"
                ).fetchone()[0]
            finally:
                connection.close()

            self.assertEqual(selected, 1)
            self.assertEqual(states, [
                (456, web_server.STATE_SELECTED, None),
                (789, web_server.STATE_SELECTED, None),
                (900, web_server.STATE_ERROR, None),
            ])
            self.assertEqual(queue_items, [
                ("123:456", web_server.STATUS_PENDING_CHECK, 0, None, None, "", ""),
                ("123:789", web_server.STATUS_PENDING_CHECK, 0, None, None, "", ""),
                ("123:900", web_server.STATUS_FAILED, 3, "terminal error", 30, "", ""),
            ])
            self.assertEqual(retry_count, 0)

    def test_toggle_file_wraps_state_and_queue_updates_in_one_transaction(self):
        with tempfile.NamedTemporaryFile(suffix=".sqlite3") as database_file:
            connection = sqlite3.connect(database_file.name)
            try:
                connection.executescript("""
                    CREATE TABLE files (
                        chat_id INTEGER NOT NULL,
                        message_id INTEGER NOT NULL,
                        state INTEGER NOT NULL,
                        force_overwrite INTEGER NOT NULL DEFAULT 0,
                        PRIMARY KEY (chat_id, message_id)
                    );
                    CREATE TABLE queue_items (
                        key TEXT PRIMARY KEY,
                        status TEXT NOT NULL,
                        attempts INTEGER DEFAULT 0,
                        last_error TEXT,
                        last_attempt_time REAL,
                        local_path TEXT DEFAULT '',
                        compressed_path TEXT DEFAULT '',
                        updated_at REAL
                    );
                    CREATE TABLE queue_retry (key TEXT PRIMARY KEY);
                    INSERT INTO files (chat_id, message_id, state)
                    VALUES (123, 456, 4);
                    INSERT INTO queue_items (key, status, attempts, last_error)
                    VALUES ('123:456', 'failed', 3, 'old error');
                    INSERT INTO queue_retry (key) VALUES ('123:456');
                """)
                connection.commit()
            finally:
                connection.close()

            with patch.object(web_server, "DB_PATH", database_file.name):
                response = self.client.post(
                    "/backup/file/123/456/toggle?topic_id=1",
                    headers={"Origin": "http://localhost"},
                )

            self.assertEqual(response.status_code, 302)
            connection = sqlite3.connect(database_file.name)
            try:
                file_state = connection.execute(
                    "SELECT state FROM files WHERE chat_id=123 AND message_id=456"
                ).fetchone()[0]
                queue_item = connection.execute(
                    "SELECT status, attempts, last_error FROM queue_items WHERE key='123:456'"
                ).fetchone()
                retry_count = connection.execute(
                    "SELECT COUNT(*) FROM queue_retry WHERE key='123:456'"
                ).fetchone()[0]
            finally:
                connection.close()

            self.assertEqual(file_state, web_server.STATE_SELECTED)
            self.assertEqual(queue_item, (web_server.STATUS_PENDING_CHECK, 0, None))
            self.assertEqual(retry_count, 0)

    def test_toggle_file_reselects_uploaded_and_skipped_and_requeues_terminal_jobs(self):
        with tempfile.NamedTemporaryFile(suffix=".sqlite3") as database_file:
            connection = sqlite3.connect(database_file.name)
            try:
                connection.executescript("""
                    CREATE TABLE files (
                        chat_id INTEGER NOT NULL,
                        message_id INTEGER NOT NULL,
                        state INTEGER NOT NULL,
                        md5 TEXT,
                        force_overwrite INTEGER NOT NULL DEFAULT 0,
                        PRIMARY KEY (chat_id, message_id)
                    );
                    CREATE TABLE queue_items (
                        key TEXT PRIMARY KEY,
                        status TEXT NOT NULL,
                        attempts INTEGER DEFAULT 0,
                        last_error TEXT,
                        last_attempt_time REAL,
                        local_path TEXT DEFAULT '',
                        compressed_path TEXT DEFAULT '',
                        updated_at REAL
                    );
                    CREATE TABLE queue_retry (key TEXT PRIMARY KEY);
                    INSERT INTO files (chat_id, message_id, state, md5) VALUES
                        (123, 456, 2, 'old-md5'), (123, 789, 3, 'old-md5');
                    INSERT INTO queue_items (key, status, attempts, last_error, local_path, compressed_path) VALUES
                        ('123:456', 'completed', 1, NULL, '/tmp/partial-1', '/tmp/compressed-1'),
                        ('123:789', 'completed', 2, NULL, '/tmp/partial-2', '/tmp/compressed-2');
                    INSERT INTO queue_retry (key) VALUES ('123:456'), ('123:789');
                """)
                connection.commit()
            finally:
                connection.close()

            with patch.object(web_server, "DB_PATH", database_file.name):
                for message_id in (456, 789):
                    response = self.client.post(
                        f"/backup/file/123/{message_id}/toggle?topic_id=1",
                        headers={"Origin": "http://localhost"},
                    )
                    self.assertEqual(response.status_code, 302)

            connection = sqlite3.connect(database_file.name)
            try:
                states = connection.execute(
                    "SELECT message_id, state FROM files ORDER BY message_id"
                ).fetchall()
                queue_items = connection.execute(
                    "SELECT key, status, attempts, last_error, local_path, compressed_path "
                    "FROM queue_items ORDER BY key"
                ).fetchall()
                file_md5s = connection.execute(
                    "SELECT md5 FROM files ORDER BY message_id"
                ).fetchall()
                retry_count = connection.execute("SELECT COUNT(*) FROM queue_retry").fetchone()[0]
            finally:
                connection.close()

            self.assertEqual(states, [
                (456, web_server.STATE_SELECTED),
                (789, web_server.STATE_SELECTED),
            ])
            self.assertEqual(queue_items, [
                ("123:456", web_server.STATUS_PENDING_CHECK, 0, None, "", ""),
                ("123:789", web_server.STATUS_PENDING_CHECK, 0, None, "", ""),
            ])
            self.assertEqual(file_md5s, [(None,), (None,)])
            self.assertEqual(retry_count, 0)

    def test_select_unuploaded_reselects_terminal_files_and_resets_queue(self):
        with tempfile.NamedTemporaryFile(suffix=".sqlite3") as database_file:
            connection = sqlite3.connect(database_file.name)
            try:
                connection.executescript("""
                    CREATE TABLE files (
                        chat_id INTEGER NOT NULL,
                        message_id INTEGER NOT NULL,
                        topic_id INTEGER NOT NULL,
                        state INTEGER NOT NULL,
                        md5 TEXT,
                        force_overwrite INTEGER NOT NULL DEFAULT 0,
                        PRIMARY KEY (chat_id, message_id)
                    );
                    CREATE TABLE queue_items (
                        key TEXT PRIMARY KEY,
                        chat_id INTEGER NOT NULL,
                        topic_id INTEGER NOT NULL,
                        status TEXT NOT NULL,
                        attempts INTEGER DEFAULT 0,
                        last_error TEXT,
                        last_attempt_time REAL,
                        updated_at REAL,
                        local_path TEXT DEFAULT '',
                        compressed_path TEXT DEFAULT ''
                    );
                    CREATE TABLE queue_retry (key TEXT PRIMARY KEY);
                    CREATE TABLE chat_stats (chat_id INTEGER PRIMARY KEY, errors INTEGER DEFAULT 0);
                    INSERT INTO files (chat_id, message_id, topic_id, state, md5) VALUES
                        (123, 10, 7, 0, NULL),
                        (123, 20, 7, 1, NULL),
                        (123, 30, 7, 4, NULL),
                        (123, 40, 7, 2, 'uploaded-md5'),
                        (123, 50, 7, 3, 'skipped-md5');
                    INSERT INTO queue_items VALUES
                        ('123:30', 123, 7, 'failed', 3, 'old error', 10, 10, '/tmp/error', ''),
                        ('123:40', 123, 7, 'completed', 2, 'old error', 20, 20, '/tmp/uploaded', '/tmp/compressed-1'),
                        ('123:50', 123, 7, 'completed', 4, 'old error', 30, 30, '/tmp/skipped', '/tmp/compressed-2');
                    INSERT INTO queue_retry VALUES ('123:30'), ('123:40'), ('123:50');
                    INSERT INTO chat_stats VALUES (123, 1);
                """)
                connection.commit()
            finally:
                connection.close()

            with patch.object(web_server, "DB_PATH", database_file.name):
                response = self.client.post(
                    "/backup/topic/123/7/select_unuploaded",
                    headers={"Origin": "http://localhost"},
                )

            self.assertEqual(response.status_code, 302)
            connection = sqlite3.connect(database_file.name)
            try:
                states = connection.execute(
                    "SELECT message_id, state, md5 FROM files ORDER BY message_id"
                ).fetchall()
                queue_items = connection.execute(
                    "SELECT key, status, attempts, last_error, last_attempt_time, "
                    "local_path, compressed_path FROM queue_items ORDER BY key"
                ).fetchall()
                retries = connection.execute("SELECT COUNT(*) FROM queue_retry").fetchone()[0]
                errors = connection.execute("SELECT errors FROM chat_stats WHERE chat_id=123").fetchone()[0]
            finally:
                connection.close()

            self.assertEqual(states, [
                (10, web_server.STATE_SELECTED, None),
                (20, web_server.STATE_SELECTED, None),
                (30, web_server.STATE_SELECTED, None),
                (40, web_server.STATE_UPLOADED, "uploaded-md5"),
                (50, web_server.STATE_SKIPPED, "skipped-md5"),
            ])
            self.assertEqual(queue_items, [
                ("123:30", web_server.STATUS_PENDING_CHECK, 0, None, None, "/tmp/error", ""),
                ("123:40", web_server.STATUS_COMPLETED, 2, "old error", 20, "/tmp/uploaded", "/tmp/compressed-1"),
                ("123:50", web_server.STATUS_COMPLETED, 4, "old error", 30, "/tmp/skipped", "/tmp/compressed-2"),
            ])
            self.assertEqual(retries, 2)
            self.assertEqual(errors, 0)

            with patch.object(web_server, "DB_PATH", database_file.name):
                response = self.client.post(
                    "/backup/topic/123/7/select_all",
                    headers={"Origin": "http://localhost"},
                )
            self.assertEqual(response.status_code, 302)
            connection = sqlite3.connect(database_file.name)
            try:
                all_states = connection.execute(
                    "SELECT message_id, state, md5 FROM files ORDER BY message_id"
                ).fetchall()
            finally:
                connection.close()
            self.assertEqual(all_states, [
                (10, web_server.STATE_SELECTED, None),
                (20, web_server.STATE_SELECTED, None),
                (30, web_server.STATE_SELECTED, None),
                (40, web_server.STATE_SELECTED, None),
                (50, web_server.STATE_SELECTED, None),
            ])

    def test_chat_ids_setting_is_normalized_before_web_iteration(self):
        cases = (
            ('["123", 123, "bad", null, 456]', [123, 456]),
            ('{"chat": 123}', []),
            ('123', []),
            ('null', []),
            ('not-json', []),
        )
        for raw_value, expected in cases:
            with self.subTest(raw_value=raw_value):
                connection = Mock()
                connection.execute.return_value.fetchone.return_value = {"value": raw_value}
                with patch.object(web_server, "get_db", return_value=connection):
                    self.assertEqual(web_server.get_chat_ids_from_settings(), expected)
                connection.close.assert_called_once_with()

    def test_cleanup_protects_files_referenced_by_queue(self):
        queued_file = os.path.join(
            web_server.PROJECT_DIR, "downloads", "100_Chat", "General", "200_video.mp4"
        )
        compressed_file = queued_file.replace(".mp4", "_compressed.mp4")
        protected = {queued_file, compressed_file}
        self.assertTrue(web_server._is_protected_cleanup_path(
            queued_file, protected
        ))
        self.assertTrue(web_server._is_protected_cleanup_path(
            queued_file + ".tmp", protected
        ))
        self.assertTrue(web_server._is_protected_cleanup_path(
            compressed_file + ".tmp", protected
        ))
        self.assertFalse(web_server._is_protected_cleanup_path(
            queued_file + "_orphan.tmp", set()
        ))

    def test_cleanup_uses_database_download_directory(self):
        with tempfile.NamedTemporaryFile(suffix=".sqlite3") as database_file:
            connection = sqlite3.connect(database_file.name)
            try:
                connection.execute(
                    "CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT)"
                )
                connection.execute(
                    "INSERT INTO settings (key, value) VALUES (?, ?)",
                    ("paths", json.dumps({"download_dir": "custom-downloads"})),
                )
                connection.commit()
            finally:
                connection.close()

            with (
                patch.object(web_server, "DB_PATH", database_file.name),
                patch.object(web_server, "DOWNLOAD_DIR", "env-fallback"),
            ):
                self.assertEqual(
                    web_server._download_dir_path(),
                    os.path.join(PROJECT_DIR, "custom-downloads"),
                )

    def test_yandex_preview_uses_database_upload_root(self):
        with tempfile.NamedTemporaryFile(suffix=".sqlite3") as database_file:
            connection = sqlite3.connect(database_file.name)
            try:
                connection.execute(
                    "CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT)"
                )
                connection.execute(
                    "INSERT INTO settings (key, value) VALUES (?, ?)",
                    ("upload", json.dumps({"base_path": "/custom/archive"})),
                )
                connection.commit()
            finally:
                connection.close()

            with patch.object(web_server, "DB_PATH", database_file.name):
                self.assertEqual(web_server._backup_root_path(), "/custom/archive")
                self.assertTrue(web_server._is_safe_backup_disk_path(
                    "/custom/archive/chat/video.mp4"
                ))
                self.assertFalse(web_server._is_safe_backup_disk_path(
                    "/tg_backup/chat/video.mp4"
                ))

    def test_yandex_disk_root_is_supported_as_backup_root(self):
        with tempfile.NamedTemporaryFile(suffix=".sqlite3") as database_file:
            connection = sqlite3.connect(database_file.name)
            try:
                connection.execute(
                    "CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT)"
                )
                connection.execute(
                    "INSERT INTO settings (key, value) VALUES (?, ?)",
                    ("upload", json.dumps({"base_path": "/"})),
                )
                connection.commit()
            finally:
                connection.close()

            with patch.object(web_server, "DB_PATH", database_file.name):
                self.assertEqual(web_server._backup_root_path(), "/")
                self.assertTrue(web_server._is_within_backup_disk_path(
                    "/chat/video.mp4"
                ))
                self.assertTrue(web_server._is_safe_backup_disk_path(
                    "/chat/video.mp4"
                ))
                self.assertFalse(web_server._is_within_backup_disk_path(
                    "/../outside/video.mp4"
                ))

    def test_yandex_preview_rejects_paths_outside_backup_root(self):
        root = web_server._backup_root_path()
        self.assertTrue(web_server._is_safe_backup_disk_path(
            f"{root}/chat/video.mp4"
        ))
        self.assertTrue(web_server._is_safe_backup_disk_path(
            f"{root}/chat/topic/video.mp4"
        ))
        for path in (
            "/etc/passwd",
            f"{root}/../secret",
            f"{root}/chat//video.mp4",
            f"{root}/chat/topic/..",
            f"{root}/chat/topic/",
            f"{root}/chat/topic/file\nname.mp4",
        ):
            with self.subTest(path=path):
                self.assertFalse(web_server._is_safe_backup_disk_path(path))

    def test_pid_reuse_does_not_target_an_unrelated_process(self):
        with tempfile.NamedTemporaryFile(mode="w", delete=False) as pid_file:
            pid_file.write("12345")
            pid_path = pid_file.name
        try:
            process = Mock()
            process.is_running.return_value = True
            process.status.return_value = psutil.STATUS_RUNNING
            process.cwd.return_value = "/tmp/unrelated-project"
            process.cmdline.return_value = ["python", "main.py"]
            with patch.object(web_server, "PID_FILE", pid_path):
                with patch.object(web_server.psutil, "Process", return_value=process):
                    self.assertIsNone(web_server.get_backup_pid())
        finally:
            os.unlink(pid_path)

    def test_running_check_uses_configured_lock_file(self):
        with patch.object(web_server, "LOCK_FILE", "/tmp/custom-backup.lock"):
            with patch.object(web_server, "is_instance_locked", return_value=True) as locked:
                with patch.object(web_server, "get_backup_pid", return_value=None):
                    self.assertTrue(web_server.is_running())
        locked.assert_called_once_with("/tmp/custom-backup.lock")


    def _mock_yadisk_file_response(self, filename, upstream_content_type):
        link_response = Mock(status_code=200)
        link_response.json.return_value = {"href": "https://download.example/file"}
        file_response = Mock(status_code=200)
        file_response.headers = {
            "Content-Type": upstream_content_type,
            "Content-Length": "7",
        }
        file_response.iter_content.return_value = [b"payload"]
        file_response.close = Mock()
        return link_response, file_response

    def test_yadisk_preview_forces_safe_type_and_attachment_for_unknown_files(self):
        link_response, file_response = self._mock_yadisk_file_response(
            "payload.html", "text/html"
        )
        with (
            patch.object(web_server, "YA_TOKEN", "test-token"),
            patch.object(web_server, "_disk_link_cache", {}),
            patch.object(web_server.requests, "get", side_effect=[link_response, file_response]),
        ):
            response = self.client.get(
                "/backup/yadisk/file",
                query_string={"path": "/tg_backup/chat/topic/payload.html"},
            )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.content_type, "application/octet-stream")
        self.assertTrue(response.headers["Content-Disposition"].startswith("attachment;"))
        self.assertEqual(response.headers["X-Content-Type-Options"], "nosniff")
        self.assertEqual(response.get_data(), b"payload")

    def test_yadisk_preview_keeps_inline_media_with_forced_mime_type(self):
        link_response, file_response = self._mock_yadisk_file_response(
            "photo.jpg", "text/html"
        )
        with (
            patch.object(web_server, "YA_TOKEN", "test-token"),
            patch.object(web_server, "_disk_link_cache", {}),
            patch.object(web_server.requests, "get", side_effect=[link_response, file_response]),
        ):
            response = self.client.get(
                "/backup/yadisk/file",
                query_string={"path": "/tg_backup/chat/topic/photo.jpg"},
            )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.content_type, "image/jpeg")
        self.assertTrue(response.headers["Content-Disposition"].startswith("inline;"))
        self.assertEqual(response.headers["X-Content-Type-Options"], "nosniff")
        self.assertEqual(response.get_data(), b"payload")

    def test_project_paths_are_relative_to_source_tree(self):
        self.assertTrue(os.path.isfile(os.path.join(PROJECT_DIR, "main.py")))
        self.assertTrue(os.path.isfile(os.path.join(PROJECT_DIR, "web", "server.py")))


if __name__ == "__main__":
    unittest.main()
