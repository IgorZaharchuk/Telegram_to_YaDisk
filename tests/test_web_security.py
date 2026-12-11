import os
import tempfile
import unittest
from unittest.mock import Mock, patch

import psutil
import web.server as web_server
from application_service import OperationResult
from web.server import PROJECT_DIR, app


class WebSecurityTests(unittest.TestCase):
    def setUp(self):
        self.client = app.test_client()


    def test_invalid_chat_ids_return_not_found_without_database_calls(self):
        with patch.object(web_server, "call_db") as call_db:
            for path in (
                "/backup/chat/not-a-number",
                "/backup/api/chat/not-a-number/status",
                "/backup/chat/not-a-number/topic/1",
            ):
                with self.subTest(path=path):
                    response = self.client.get(path)
                    self.assertEqual(response.status_code, 404)
        call_db.assert_not_called()

    def test_invalid_chat_ids_in_topic_mutations_return_not_found(self):
        paths = (
            "/backup/topic/not-a-number/1/select",
            "/backup/topic/not-a-number/1/deselect",
            "/backup/topic/not-a-number/1/deselect_all",
            "/backup/topic/not-a-number/1/select_new",
            "/backup/topic/not-a-number/1/reset_errors",
        )
        with patch.object(web_server, "call_db") as call_db:
            for path in paths:
                with self.subTest(path=path):
                    response = self.client.post(
                        path, headers={"Origin": "http://localhost"}
                    )
                    self.assertEqual(response.status_code, 404)
        call_db.assert_not_called()

    def test_cpu_percent_matches_worker_monitor_for_two_three_and_four_cores(self):
        previous_per_cpu = [100, 20, 30, 400, 10, 5, 5, 10]
        current_per_cpu = [150, 30, 45, 600, 15, 7, 8, 15]

        for logical_cpus in (2, 3, 4):
            with self.subTest(logical_cpus=logical_cpus):
                previous = [value * logical_cpus for value in previous_per_cpu]
                current = [value * logical_cpus for value in current_per_cpu]
                self.assertEqual(
                    web_server._cpu_percent_from_proc_stat(current, previous),
                    40.0,
                )

    def test_cpu_percent_counts_steal_as_busy_like_psutil(self):
        previous = [0, 0, 0, 400, 0, 0, 0, 0]
        current = [0, 0, 0, 800, 0, 0, 0, 200]
        self.assertEqual(
            web_server._cpu_percent_from_proc_stat(current, previous),
            20.0,
        )

    def test_cpu_percent_rejects_missing_or_reset_counters(self):
        self.assertIsNone(web_server._cpu_percent_from_proc_stat([0] * 7, [0] * 7))
        self.assertIsNone(web_server._cpu_percent_from_proc_stat([0] * 8, [1] * 8))
        self.assertIsNone(web_server._cpu_percent_from_proc_stat([0] * 8, [0] * 8))

    def test_read_log_returns_only_requested_tail(self):
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", delete=False) as stream:
            path = stream.name
            stream.writelines(f"line-{number}\n" for number in range(10000))
        try:
            self.assertEqual(
                web_server.read_log(path, 3),
                ["line-9997\n", "line-9998\n", "line-9999\n"],
            )
            self.assertEqual(web_server.read_log(path, 0), [])
        finally:
            os.unlink(path)

    def test_read_log_returns_empty_for_missing_file(self):
        with tempfile.TemporaryDirectory() as directory:
            self.assertEqual(web_server.read_log(os.path.join(directory, "missing.log")), [])

    def test_read_log_returns_empty_when_file_cannot_be_read(self):
        with patch("builtins.open", side_effect=PermissionError("denied")):
            self.assertEqual(web_server.read_log("/protected/backup.log"), [])

    def test_logs_route_clamps_page_to_available_range(self):
        with (
            patch.object(web_server, "read_log", return_value=["line\\n"]),
            patch.object(web_server, "render_template", return_value="ok") as render,
        ):
            response = self.client.get("/backup/logs?page=999")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(render.call_args.kwargs["page"], 1)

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

    def test_settings_window_removal_uses_original_persisted_index(self):
        settings = {
            "windows": [
                {"start": 900, "end": "10:00"},
                {"start": "09:00", "end": "10:00"},
            ],
            "auto_backup_enabled": False,
        }
        with (
            patch.object(web_server, "call_db", return_value=settings),
            patch.object(web_server, "is_running", return_value=False),
            patch.object(web_server, "latest_local_backup", return_value=None),
            patch.object(web_server, "local_backup_count", return_value=0),
        ):
            response = self.client.get("/backup/settings")

        self.assertEqual(response.status_code, 200)
        self.assertIn(b"/backup/settings/remove_window/1", response.data)
        self.assertNotIn(b"/backup/settings/remove_window/0", response.data)

    def test_auto_toggle_is_ignored_without_schedule_windows(self):
        with patch.object(web_server, "call_db", return_value=[]) as call_db:
            response = self.client.post(
                "/backup/settings/toggle_auto",
                headers={"Origin": "http://localhost"},
            )
        self.assertEqual(response.status_code, 302)
        call_db.assert_called_once_with("get_windows")

    def test_manual_database_backup_starts_in_background(self):
        state = {
            "active_queue": False,
            "active_scan": False,
            "upload_settings": {"base_path": "/custom/archive"},
        }
        with (
            patch.object(web_server, "acquire_instance_lock", side_effect=[101, 202]),
            patch.object(web_server, "call_db", return_value=state),
            patch.object(web_server, "_save_db_backup_status") as save_status,
            patch.object(web_server.threading, "Thread") as thread_factory,
        ):
            response = self.client.post(
                "/backup/settings/db-backup",
                data={"keep_count": "7"},
                headers={"Origin": "http://localhost"},
            )

        self.assertEqual(response.status_code, 302)
        self.assertIn("/backup/settings?", response.headers["Location"])
        save_status.assert_called_once()
        thread_factory.assert_called_once()
        thread_factory.return_value.start.assert_called_once()

    def test_manual_database_backup_marks_orphaned_job_interrupted(self):
        running = {
            "status": "running",
            "stage": "upload",
            "message": "Загрузка копии",
            "updated_at": 123.0,
        }
        with (
            patch.object(web_server, "call_db", side_effect=[running, None]) as call_db,
            patch.object(web_server, "acquire_instance_lock", return_value=303) as acquire,
            patch.object(web_server, "release_instance_lock") as release,
        ):
            response = self.client.get("/backup/settings/db-backup/status")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.get_json()["status"]["status"], "interrupted")
        self.assertIn("прерван", response.get_json()["status"]["message"])
        self.assertEqual(call_db.call_args.args[0], "set_app_state")
        acquire.assert_called_once_with(web_server.DB_BACKUP_LOCK_FILE)
        release.assert_called_once_with(303)

    def test_add_chat_uses_shared_telegram_verification_service(self):
        with patch.object(
            web_server, "call_application",
            return_value=OperationResult(True, "ok", 12345),
        ) as call_application:
            response = self.client.post(
                "/backup/settings/add_chat",
                data={"chat_id": "https://t.me/Public_Channel"},
                headers={"Origin": "http://localhost"},
            )
        self.assertEqual(response.status_code, 302)
        call_application.assert_called_once_with(
            "resolve_and_add_chat", "https://t.me/Public_Channel", timeout=50
        )

    def test_force_kill_route_uses_graceful_shared_shutdown(self):
        with patch.object(
            web_server, "call_application",
            return_value=OperationResult(True, "killed", (123, 456.0)),
        ) as call_application:
            response = self.client.post(
                "/backup/force_kill",
                headers={"Origin": "http://localhost"},
            )
        self.assertEqual(response.status_code, 302)
        call_application.assert_called_once_with(
            "force_stop_backup", web_server.PID_FILE, web_server.MAIN_PY, timeout=10
        )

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

    def test_yandex_preview_post_accepts_paths_and_returns_links(self):
        link_response = Mock(status_code=200)
        link_response.json.return_value = {"href": "https://download.example/file"}
        with (
            patch.object(web_server, "YA_TOKEN", "test-token"),
            patch.object(web_server, "_disk_link_cache", {}),
            patch.object(web_server, "call_db", return_value={"base_path": "/tg_backup"}),
            patch.object(web_server.requests, "get", return_value=link_response) as request_get,
        ):
            response = self.client.post(
                "/backup/yadisk/links",
                json={"paths": ["/tg_backup/chat/topic/video.mp4"]},
                headers={"Origin": "http://localhost"},
            )
        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response.get_json(),
            {"/tg_backup/chat/topic/video.mp4": "https://download.example/file"},
        )
        request_get.assert_called_once()

    def test_yandex_preview_post_rejects_invalid_payload_and_unsafe_paths(self):
        headers = {"Origin": "http://localhost"}
        invalid_payload = self.client.post(
            "/backup/yadisk/links", json={"paths": "not-a-list"}, headers=headers
        )
        with (
            patch.object(web_server, "YA_TOKEN", "test-token"),
            patch.object(web_server, "call_db", return_value={"base_path": "/tg_backup"}),
        ):
            unsafe_path = self.client.post(
                "/backup/yadisk/links",
                json={"paths": ["/tg_backup/../outside/file.mp4"]},
                headers=headers,
            )
        self.assertEqual(invalid_payload.status_code, 400)
        self.assertEqual(unsafe_path.status_code, 400)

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
            with (
                patch.object(web_server, "PID_FILE", pid_path),
                patch.object(web_server, "LOCK_FILE", os.path.join(tempfile.gettempdir(), "unused-backup.lock")),
                patch("helpers.is_instance_locked", return_value=False),
                patch("helpers.psutil.Process", return_value=process),
            ):
                self.assertFalse(web_server.is_running())
        finally:
            os.unlink(pid_path)

    def test_running_check_uses_configured_process_paths(self):
        with (
            patch.object(web_server, "LOCK_FILE", "/tmp/custom-backup.lock"),
            patch.object(web_server, "is_main_running", return_value=True) as running,
        ):
            self.assertTrue(web_server.is_running())
        running.assert_called_once_with(
            web_server.PID_FILE, "/tmp/custom-backup.lock", web_server.MAIN_PY
        )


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

    def test_topic_media_links_stay_on_streaming_preview_proxy(self):
        page = {
            "files": [{
                "state": 2, "remote_filename": "photo.jpg", "filename": "photo.jpg",
                "file_type": "photo", "size": 1024, "message_id": 456,
            }],
            "chat_name": "chat",
            "topic": {"topic_name": "topic"},
            "stats": {"total": 1, "uploaded": 1, "selected": 0, "new": 0, "error": 0},
            "total": 1,
        }
        with patch.object(
            web_server, "call_db",
            side_effect=[page, {"base_path": "/tg_backup"}],
        ):
            response = self.client.get("/backup/chat/123/topic/7")

        self.assertEqual(response.status_code, 200)
        self.assertIn(b"/backup/yadisk/file?path=", response.data)
        self.assertNotIn(b"data-disk-path", response.data)
        self.assertNotIn(b"/backup/yadisk/links", response.data)
        self.assertNotIn(b"downloader.disk.yandex.ru", response.data)

    def test_project_paths_are_relative_to_source_tree(self):
        self.assertTrue(os.path.isfile(os.path.join(PROJECT_DIR, "main.py")))
        self.assertTrue(os.path.isfile(os.path.join(PROJECT_DIR, "web", "server.py")))


if __name__ == "__main__":
    unittest.main()
