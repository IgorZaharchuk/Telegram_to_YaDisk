import asyncio
import os
import subprocess
import signal
import tempfile
from types import SimpleNamespace
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

from application_service import ApplicationService, OperationResult
from helpers import acquire_instance_lock, release_instance_lock


class ApplicationServiceTests(unittest.IsolatedAsyncioTestCase):
    def make_service(self, directory, database, **kwargs):
        return ApplicationService(
            database,
            Path(directory) / "backup.lock",
            kwargs.pop("process_running", lambda: False),
            download_base_dir=directory,
            **kwargs,
        )

    def test_chat_identifier_normalization_is_strict(self):
        normalize = ApplicationService.normalize_chat_identifier
        self.assertEqual(normalize("-1001234567890"), "-1001234567890")
        self.assertEqual(normalize("https://t.me/Public_Channel"), "Public_Channel")
        self.assertIsNone(normalize("https://t.me/+invite-token"))
        self.assertIsNone(normalize("https://t.me/Public_Channel/123"))
        self.assertIsNone(normalize("http://t.me/Public_Channel"))
        self.assertIsNone(normalize("@Public_Channel"))

    async def test_start_backup_uses_detached_worker_process_and_reaps_it(self):
        with tempfile.TemporaryDirectory() as directory:
            service = self.make_service(directory, Mock())
            with (
                patch("application_service.subprocess.Popen") as popen,
                patch("application_service.threading.Thread") as thread_factory,
            ):
                process = popen.return_value
                process.pid = 321
                result = await service.start_backup(["python", "main.py"], directory)

        self.assertEqual(result, OperationResult(True, "started", 321))
        popen.assert_called_once_with(
            ["python", "main.py"],
            cwd=directory,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        thread_factory.assert_called_once_with(
            target=process.wait,
            name="backup-reaper-321",
            daemon=True,
        )
        thread_factory.return_value.start.assert_called_once_with()

    async def test_full_scan_clears_progress_before_launch(self):
        with tempfile.TemporaryDirectory() as directory:
            database = Mock()
            database.clear_scan_progress = AsyncMock()
            service = self.make_service(directory, database)
            with patch("application_service.subprocess.Popen") as popen:
                popen.return_value.pid = 654
                result = await service.start_full_scan(
                    ["python", "main.py"], directory, chat_id=123
                )

        self.assertEqual(result, OperationResult(True, "started", 654))
        database.clear_scan_progress.assert_awaited_once()
        popen.assert_called_once_with(
            ["python", "main.py", "--scan-only", "--full-scan", "--chat-id=123"],
            cwd=directory,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )

    async def test_full_scan_does_not_clear_progress_when_worker_is_running(self):
        database = Mock()
        database.clear_scan_progress = AsyncMock()
        with tempfile.TemporaryDirectory() as directory:
            service = self.make_service(
                directory, database, process_running=lambda: True
            )
            with patch("application_service.subprocess.Popen") as popen:
                result = await service.start_full_scan(["python", "main.py"], directory)

        self.assertEqual(result, OperationResult(False, "running"))
        database.clear_scan_progress.assert_not_awaited()
        popen.assert_not_called()

    async def test_force_stop_sends_term_then_kill_to_same_identity(self):
        identity = (123, 456.0)
        with tempfile.TemporaryDirectory() as directory:
            service = self.make_service(directory, Mock())
            with (
                patch("application_service.get_owned_main_identity", return_value=identity),
                patch("application_service.signal_owned_main", side_effect=[True, True]) as signal_main,
                patch("application_service.asyncio.sleep", new=AsyncMock()) as sleep,
            ):
                result = await service.force_stop_backup("backup.pid", "main.py")

        self.assertEqual(result, OperationResult(True, "killed", identity))
        self.assertEqual([call.args[2] for call in signal_main.call_args_list], [signal.SIGTERM, signal.SIGKILL])
        self.assertTrue(all(call.kwargs["expected_identity"] == identity for call in signal_main.call_args_list))
        sleep.assert_awaited_once_with(3.0)

    async def test_clear_queue_runs_under_shared_lock(self):
        with tempfile.TemporaryDirectory() as directory:
            database = Mock()
            database.clear_queue = AsyncMock(return_value=7)
            service = self.make_service(directory, database)

            result = await service.clear_queue()

            self.assertEqual(result, OperationResult(True, "ok", 7))
            database.clear_queue.assert_awaited_once()
            self.assertTrue(Path(directory, "backup.lock").exists())

    async def test_maintenance_is_rejected_when_worker_is_running(self):
        with tempfile.TemporaryDirectory() as directory:
            database = Mock()
            database.clear_queue = AsyncMock()
            service = self.make_service(
                directory, database, process_running=lambda: True
            )

            result = await service.clear_queue()

            self.assertEqual(result, OperationResult(False, "running"))
            database.clear_queue.assert_not_awaited()

    async def test_maintenance_is_rejected_when_lock_is_busy(self):
        with tempfile.TemporaryDirectory() as directory:
            database = Mock()
            database.clear_queue = AsyncMock()
            service = self.make_service(directory, database)
            lock_fd = acquire_instance_lock(service.lock_path)
            try:
                result = await service.clear_queue()
            finally:
                release_instance_lock(lock_fd)

            self.assertEqual(result, OperationResult(False, "busy"))
            database.clear_queue.assert_not_awaited()

    async def test_resolve_and_add_chat_checks_membership_before_database_write(self):
        from pyrogram.enums import ChatMemberStatus

        with tempfile.TemporaryDirectory() as directory:
            database = Mock()
            database.get_download_dir = AsyncMock(return_value="downloads")
            database.add_chat_id = AsyncMock()
            client = Mock()
            client.is_connected = True
            client.start = AsyncMock()
            client.stop = AsyncMock()
            caller_loop = asyncio.get_running_loop()
            client_loops = []

            async def get_chat(identifier):
                client_loops.append(asyncio.get_running_loop())
                return SimpleNamespace(id=-1001234567890)

            client.get_chat = AsyncMock(side_effect=get_chat)
            client.get_chat_member = AsyncMock(return_value=SimpleNamespace(
                status=ChatMemberStatus.MEMBER, is_member=True
            ))
            service = self.make_service(directory, database)
            with (
                patch.dict(os.environ, {
                    "API_ID": "12345",
                    "API_HASH": "test-hash",
                    "STRING_SESSION": "test-session",
                }),
                patch("pyrogram.Client", return_value=client) as client_factory,
            ):
                result = await service.resolve_and_add_chat("https://t.me/Public_Channel")

            self.assertEqual(result, OperationResult(True, "ok", -1001234567890))
            client_factory.assert_called_once()
            client.get_chat.assert_awaited_once_with("Public_Channel")
            self.assertEqual(len(client_loops), 1)
            self.assertIsNot(client_loops[0], caller_loop)
            client.get_chat_member.assert_awaited_once_with(-1001234567890, "me")
            database.add_chat_id.assert_awaited_once_with(-1001234567890)
            client.stop.assert_awaited_once()

    async def test_resolve_and_add_chat_times_out_and_stops_client(self):
        with tempfile.TemporaryDirectory() as directory:
            database = Mock()
            database.get_download_dir = AsyncMock(return_value="downloads")
            database.add_chat_id = AsyncMock()
            client = Mock()
            client.is_connected = True
            client.start = AsyncMock()
            client.stop = AsyncMock()
            async def slow_get_chat(identifier):
                await asyncio.sleep(0.05)
            client.get_chat = AsyncMock(side_effect=slow_get_chat)
            service = self.make_service(directory, database)
            service.TELEGRAM_RESOLVE_TIMEOUT_SECONDS = 0.01
            with (
                patch.dict(os.environ, {
                    "API_ID": "12345",
                    "API_HASH": "test-hash",
                    "STRING_SESSION": "test-session",
                }),
                patch("pyrogram.Client", return_value=client),
            ):
                result = await service.resolve_and_add_chat("https://t.me/Public_Channel")

        self.assertEqual(result, OperationResult(False, "telegram_timeout"))
        client.stop.assert_awaited_once()
        database.add_chat_id.assert_not_awaited()

    async def test_resolve_and_add_chat_rejects_non_members(self):
        from pyrogram.enums import ChatMemberStatus

        with tempfile.TemporaryDirectory() as directory:
            database = Mock()
            database.get_download_dir = AsyncMock(return_value="downloads")
            database.add_chat_id = AsyncMock()
            client = Mock()
            client.is_connected = True
            client.start = AsyncMock()
            client.stop = AsyncMock()
            client.get_chat = AsyncMock(return_value=SimpleNamespace(id=-1001234567890))
            client.get_chat_member = AsyncMock(return_value=SimpleNamespace(
                status=ChatMemberStatus.LEFT, is_member=False
            ))
            service = self.make_service(directory, database)
            with (
                patch.dict(os.environ, {
                    "API_ID": "12345",
                    "API_HASH": "test-hash",
                    "STRING_SESSION": "test-session",
                }),
                patch("pyrogram.Client", return_value=client),
            ):
                result = await service.resolve_and_add_chat("-1001234567890")

        self.assertEqual(result, OperationResult(False, "not_member"))
        database.add_chat_id.assert_not_awaited()
        client.stop.assert_awaited_once()

    async def test_error_maintenance_is_rejected_when_worker_runs(self):
        database = Mock()
        database.clear_errors = AsyncMock()
        database.reset_chat_errors = AsyncMock()
        database.reset_topic_errors = AsyncMock()
        with tempfile.TemporaryDirectory() as directory:
            service = self.make_service(
                directory, database, process_running=lambda: True
            )
            results = await asyncio.gather(
                service.clear_errors(),
                service.reset_chat_errors(10),
                service.reset_topic_errors(10, 2),
            )

        self.assertEqual(
            results,
            [
                OperationResult(False, "running"),
                OperationResult(False, "running"),
                OperationResult(False, "running"),
            ],
        )
        database.clear_errors.assert_not_awaited()
        database.reset_chat_errors.assert_not_awaited()
        database.reset_topic_errors.assert_not_awaited()

    async def test_error_maintenance_runs_under_shared_lock(self):
        database = Mock()
        database.clear_errors = AsyncMock(return_value=None)
        database.reset_chat_errors = AsyncMock(return_value=3)
        database.reset_topic_errors = AsyncMock(return_value=2)
        with tempfile.TemporaryDirectory() as directory:
            service = self.make_service(directory, database)
            results = [
                await service.clear_errors(),
                await service.reset_chat_errors(10),
                await service.reset_topic_errors(10, 2),
            ]

            self.assertEqual(
                results,
                [
                    OperationResult(True, "ok", None),
                    OperationResult(True, "ok", 3),
                    OperationResult(True, "ok", 2),
                ],
            )
            self.assertTrue(Path(directory, "backup.lock").exists())

        database.clear_errors.assert_awaited_once()
        database.reset_chat_errors.assert_awaited_once_with(10)
        database.reset_topic_errors.assert_awaited_once_with(10, 2)

    async def test_cleanup_fails_closed_when_protected_paths_cannot_be_read(self):
        with tempfile.TemporaryDirectory() as directory:
            database = Mock()
            database.get_download_dir = AsyncMock(return_value="downloads")
            database.get_queue_protected_paths = AsyncMock(
                side_effect=RuntimeError("database unavailable")
            )
            cleanup = Mock()
            service = self.make_service(directory, database, cleanup=cleanup)

            result = await service.cleanup_temporary_files()

            self.assertEqual(
                result, OperationResult(False, "database_or_cleanup_error")
            )
            cleanup.assert_not_called()

    async def test_cleanup_uses_database_paths_and_queue_protection(self):
        with tempfile.TemporaryDirectory() as directory:
            database = Mock()
            database.get_download_dir = AsyncMock(return_value="custom-downloads")
            database.get_queue_protected_paths = AsyncMock(
                return_value=["custom-downloads/active.part"]
            )
            cleanup = Mock(return_value=3)
            service = self.make_service(directory, database, cleanup=cleanup)

            result = await service.cleanup_temporary_files()

            self.assertEqual(result, OperationResult(True, "ok", 3))
            cleanup.assert_called_once_with(
                "custom-downloads",
                ["custom-downloads/active.part"],
                base_dir=Path(directory),
            )


if __name__ == "__main__":
    unittest.main()
