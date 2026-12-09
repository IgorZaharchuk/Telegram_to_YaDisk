import asyncio
import unittest
import tempfile
from pathlib import Path
import os
import stat
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from database import STATE_UNLOADED
from helpers import get_telegram_session_dir
from telegram_client import SimpleAdaptiveDownloader, TelegramDownloader


class AdaptiveDownloaderLifecycleTests(unittest.IsolatedAsyncioTestCase):
    async def test_close_releases_waiters_with_an_error(self):
        limiter = SimpleAdaptiveDownloader(
            initial_limit=1,
            min_limit=1,
            max_limit=1,
            name="test-downloader",
        )
        limiter._active_count = 1

        waiter = asyncio.create_task(limiter.acquire())
        await asyncio.sleep(0)
        await limiter.close()

        with self.assertRaises(RuntimeError):
            await asyncio.wait_for(waiter, timeout=1.0)


class TelegramClientLifecycleTests(unittest.IsolatedAsyncioTestCase):
    def test_legacy_file_session_moves_to_private_directory(self):
        with tempfile.TemporaryDirectory() as directory:
            project_dir = Path(directory) / "project"
            project_dir.mkdir()
            legacy_dir = project_dir / "downloads"
            legacy_dir.mkdir()
            legacy_session = legacy_dir / "user_session.session"
            legacy_session.touch()
            os.chmod(legacy_session, 0o644)

            with patch("helpers.__file__", str(project_dir / "helpers.py")):
                session_dir = get_telegram_session_dir(legacy_dir)

            migrated_session = session_dir / "user_session.session"
            self.assertEqual(session_dir, project_dir / "sessions")
            self.assertTrue(migrated_session.is_file())
            self.assertFalse(legacy_session.exists())
            self.assertEqual(stat.S_IMODE(session_dir.stat().st_mode), 0o700)
            self.assertEqual(stat.S_IMODE(migrated_session.stat().st_mode), 0o600)

    async def test_file_session_uses_private_directory_and_restricts_file_mode(self):
        with tempfile.TemporaryDirectory() as directory:
            session_dir = Path(directory) / "sessions"
            session_dir.mkdir(mode=0o755)
            downloader = TelegramDownloader({"api_id": 1, "api_hash": "test"})
            fake_client = unittest.mock.Mock()
            fake_client.start = AsyncMock(side_effect=lambda: (session_dir / "user_session.session").touch())
            fake_client.stop = AsyncMock()
            fake_client.is_connected = True
            fake_client.me = unittest.mock.Mock(first_name="Test")
            downloader._get_dialogs = AsyncMock(return_value={})

            with (
                patch("telegram_client.get_telegram_session_dir", return_value=session_dir),
                patch("telegram_client.Client", return_value=fake_client) as client_factory,
            ):
                self.assertTrue(await downloader.connect())

            self.assertEqual(client_factory.call_args.kwargs["workdir"], str(session_dir))
            self.assertEqual(
                stat.S_IMODE((session_dir / "user_session.session").stat().st_mode),
                0o600,
            )

    async def test_failed_dialog_load_closes_started_client(self):
        downloader = TelegramDownloader({"api_id": 1, "api_hash": "test"})
        fake_client = unittest.mock.Mock()
        fake_client.start = AsyncMock()
        fake_client.stop = AsyncMock()
        fake_client.is_connected = True
        fake_client.me = unittest.mock.Mock(first_name="Test")

        downloader._get_dialogs = AsyncMock(side_effect=RuntimeError("temporary Telegram failure"))

        with patch("telegram_client.Client", return_value=fake_client):
            self.assertFalse(await downloader.connect())

        fake_client.start.assert_awaited_once()
        fake_client.stop.assert_awaited_once()
        self.assertIsNone(downloader.client)
        self.assertIsNone(downloader._me)

    async def test_reconnect_closes_previous_client_before_replacing_it(self):
        downloader = TelegramDownloader({"api_id": 1, "api_hash": "test"})
        old_client = unittest.mock.Mock()
        old_client.is_connected = True
        old_client.stop = AsyncMock()
        downloader.client = old_client

        new_client = unittest.mock.Mock()
        new_client.start = AsyncMock()
        new_client.stop = AsyncMock()
        new_client.is_connected = True
        new_client.me = unittest.mock.Mock(first_name="Test")
        downloader._get_dialogs = AsyncMock(return_value={})

        with patch("telegram_client.Client", return_value=new_client):
            self.assertTrue(await downloader.connect())

        old_client.stop.assert_awaited_once()
        new_client.start.assert_awaited_once()
        self.assertIs(downloader.client, new_client)



class TelegramFilePersistenceTests(unittest.IsolatedAsyncioTestCase):
    async def test_save_files_to_db_builds_sanitized_remote_topic_path(self):
        downloader = object.__new__(TelegramDownloader)
        database = SimpleNamespace(
            get_chat_name=AsyncMock(return_value="tg2ya"),
            add_files=AsyncMock(return_value=[]),
        )
        downloader._get_db = AsyncMock(return_value=database)
        downloader.get_topic_id_from_message = lambda message: 3250
        downloader.get_topic_name = AsyncMock(return_value="Видео")
        downloader._has_file = lambda message: True
        downloader.get_filename_from_message = lambda message: "clip.mp4"
        downloader.get_file_type = lambda message: "video"
        downloader.get_file_size = lambda message: 123

        message = SimpleNamespace(
            id=42,
            date=None,
            file_id="telegram-file-id",
            dc_id=1,
        )
        with tempfile.TemporaryDirectory() as download_dir:
            downloader.download_dir = download_dir
            with patch.dict("os.environ", {"YA_DISK_PATH": "/tg_backup"}):
                saved = await downloader._save_files_to_db(
                    12345, [message], STATE_UNLOADED
                )

        self.assertEqual(saved, 1)
        database.add_files.assert_awaited_once()
        self.assertEqual(
            database.add_files.await_args.kwargs["remote_dir"],
            "/tg_backup/tg2ya/Видео",
        )


class TelegramTopicIdTests(unittest.TestCase):
    def setUp(self):
        self.downloader = TelegramDownloader({"api_id": 1, "api_hash": "test"})

    def test_pyrofork_message_thread_id_has_highest_priority(self):
        message = SimpleNamespace(
            message_thread_id=3249,
            topic_object_id=3250,
            reply_to_top_message_id=120,
            reply_to_message_id=145,
        )
        self.assertEqual(self.downloader.get_topic_id_from_message(message), 3249)

    def test_pyrofork_topic_object_id_is_used_when_thread_id_is_missing(self):
        message = SimpleNamespace(
            message_thread_id=None,
            topic_object_id=3250,
            reply_to_top_message_id=120,
            reply_to_message_id=145,
        )
        self.assertEqual(self.downloader.get_topic_id_from_message(message), 3250)

    def test_forum_root_id_remains_fallback_without_pyrofork_fields(self):
        message = SimpleNamespace(
            message_thread_id=None,
            topic_object_id=None,
            reply_to_top_message_id=120,
            reply_to_message_id=145,
        )
        self.assertEqual(self.downloader.get_topic_id_from_message(message), 120)

    def test_direct_reply_id_is_used_when_no_forum_root_is_available(self):
        message = SimpleNamespace(
            reply_to_top_message_id=None,
            reply_to_message_id=145,
        )
        self.assertEqual(self.downloader.get_topic_id_from_message(message), 145)

    def test_message_without_reply_is_in_general_topic(self):
        message = SimpleNamespace(
            reply_to_top_message_id=None,
            reply_to_message_id=None,
        )
        self.assertEqual(self.downloader.get_topic_id_from_message(message), 0)


if __name__ == "__main__":
    unittest.main()
