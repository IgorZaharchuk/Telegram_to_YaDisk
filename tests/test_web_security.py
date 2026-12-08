import os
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

    def test_add_chat_uses_database_manager_after_telegram_resolution(self):
        with (
            patch.object(web_server, "call_db") as call_db,
            patch.object(
                web_server.subprocess, "run",
                return_value=Mock(returncode=0, stdout='{"ok": true, "chat_id": 12345}\n'),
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
        call_db.assert_called_once_with("add_chat_id", 12345)
        release_lock.assert_called_once_with(42)

    def test_select_topic_delegates_to_database_manager(self):
        with patch.object(web_server, "call_db") as call_db:
            response = self.client.post(
                "/backup/topic/123/7/select",
                headers={"Origin": "http://localhost"},
            )
        self.assertEqual(response.status_code, 302)
        call_db.assert_called_once_with("select_topic", 123, 7)

    def test_toggle_file_delegates_transaction_to_database_manager(self):
        with patch.object(web_server, "call_db") as call_db:
            response = self.client.post(
                "/backup/file/123/456/toggle?topic_id=1",
                headers={"Origin": "http://localhost"},
            )
        self.assertEqual(response.status_code, 302)
        call_db.assert_called_once_with("toggle_file_selected", 123, 1, 456)

    def test_toggle_file_reselects_uploaded_and_skipped_through_database_manager(self):
        with patch.object(web_server, "call_db") as call_db:
            for message_id in (456, 789):
                response = self.client.post(
                    f"/backup/file/123/{message_id}/toggle?topic_id=1",
                    headers={"Origin": "http://localhost"},
                )
                self.assertEqual(response.status_code, 302)
        self.assertEqual(call_db.call_count, 2)
        self.assertEqual(call_db.call_args_list[0].args, ("toggle_file_selected", 123, 1, 456))
        self.assertEqual(call_db.call_args_list[1].args, ("toggle_file_selected", 123, 1, 789))

    def test_topic_selection_routes_delegate_to_database_manager(self):
        with patch.object(web_server, "call_db") as call_db:
            response = self.client.post(
                "/backup/topic/123/7/select_unuploaded",
                headers={"Origin": "http://localhost"},
            )
            self.assertEqual(response.status_code, 302)
            self.assertEqual(call_db.call_args.args, ("select_unuploaded_files", 123, 7))

            response = self.client.post(
                "/backup/topic/123/7/select_all",
                headers={"Origin": "http://localhost"},
            )
            self.assertEqual(response.status_code, 302)
            self.assertEqual(call_db.call_args.args, ("select_all_files", 123, 7))

    def test_chat_ids_are_read_through_database_manager(self):
        with patch.object(web_server, "call_db", return_value=[123, 456]) as call_db:
            self.assertEqual(web_server.get_chat_ids_from_settings(), [123, 456])
        call_db.assert_called_once_with("get_chat_ids", timeout=5)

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
        with (
            patch.object(web_server, "call_db", return_value="custom-downloads") as call_db,
            patch.object(web_server, "DOWNLOAD_DIR", "env-fallback"),
        ):
            self.assertEqual(
                web_server._download_dir_path(),
                os.path.join(PROJECT_DIR, "custom-downloads"),
            )
        call_db.assert_called_once_with("get_download_dir", timeout=5)

    def test_yandex_preview_uses_database_upload_root(self):
        with patch.object(
            web_server, "call_db", return_value={"base_path": "/custom/archive"}
        ) as call_db:
            self.assertEqual(web_server._backup_root_path(), "/custom/archive")
            self.assertTrue(web_server._is_safe_backup_disk_path(
                "/custom/archive/chat/video.mp4"
            ))
            self.assertFalse(web_server._is_safe_backup_disk_path(
                "/tg_backup/chat/video.mp4"
            ))
        self.assertGreaterEqual(call_db.call_count, 1)
        self.assertEqual(call_db.call_args.args[0], "get_upload_settings")

    def test_yandex_disk_root_is_supported_as_backup_root(self):
        with patch.object(web_server, "call_db", return_value={"base_path": "/"}):
            self.assertEqual(web_server._backup_root_path(), "/")
            self.assertTrue(web_server._is_within_backup_disk_path("/chat/video.mp4"))
            self.assertTrue(web_server._is_safe_backup_disk_path("/chat/video.mp4"))
            self.assertFalse(web_server._is_within_backup_disk_path("/../outside/video.mp4"))

    def test_yandex_preview_rejects_paths_outside_backup_root(self):
        with patch.object(web_server, "call_db", return_value={"base_path": "/tg_backup"}):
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
