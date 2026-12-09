import asyncio
import hashlib
import os
import time
import tempfile
import unittest
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

# telegram_bot validates these values during import; tests never start polling.
os.environ.setdefault("BOT_TOKEN", "123456:test-token")
os.environ.setdefault("ALLOWED_USERS", "1")

import telegram_client as tg_module
from telegram_client import TelegramDownloader
from telegram_bot import FloodControl, _bot_state, _telegram_request, safe_edit, watch_menu
from telegram.error import BadRequest, NetworkError, RetryAfter, TimedOut


class FakeFloodWait(Exception):
    def __init__(self, value):
        super().__init__(f"FloodWait {value}")
        self.value = value


class RateLimiterConcurrencyTests(unittest.IsolatedAsyncioTestCase):
    def test_invalid_rate_limiter_settings_are_rejected(self):
        with patch("telegram_client.HAS_AIO_LIMITER", False):
            for max_calls, period in ((0, 60), (-1, 60), (1, 0), (1, float("inf"))):
                with self.subTest(max_calls=max_calls, period=period):
                    with self.assertRaises(ValueError):
                        tg_module.RateLimiter(max_calls=max_calls, period=period)

    async def test_fallback_limiter_rechecks_slots_after_concurrent_wakeups(self):
        with patch("telegram_client.HAS_AIO_LIMITER", False):
            limiter = tg_module.RateLimiter(max_calls=2, period=0.05)
            acquired = []

            async def acquire_one():
                await limiter.acquire()
                acquired.append(time.monotonic())

            started = time.monotonic()
            await asyncio.gather(*(acquire_one() for _ in range(5)))
            elapsed = time.monotonic() - started

        self.assertEqual(len(acquired), 5)
        self.assertGreaterEqual(elapsed, 0.09)
        self.assertGreaterEqual(acquired[4] - acquired[2], 0.045)


class TelegramFloodWaitTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.flood_patch = patch.object(tg_module, "FloodWait", FakeFloodWait)
        self.flood_patch.start()
        self.sleep_patch = patch.object(tg_module.asyncio, "sleep", new_callable=AsyncMock)
        self.sleep = self.sleep_patch.start()

    async def asyncTearDown(self):
        self.sleep_patch.stop()
        self.flood_patch.stop()

    async def test_cached_download_requires_matching_stored_md5(self):
        content = b"verified cached Telegram file"
        expected_md5 = hashlib.md5(content).hexdigest()
        db = SimpleNamespace(get_file_md5=AsyncMock(return_value=expected_md5))
        downloader = TelegramDownloader.__new__(TelegramDownloader)
        downloader._get_db = AsyncMock(return_value=db)

        with tempfile.NamedTemporaryFile() as local_file:
            local_file.write(content)
            local_file.flush()

            self.assertTrue(await downloader._is_valid_cached_download(
                local_file.name, len(content), 100, 200
            ))

            db.get_file_md5.return_value = "0" * 32
            self.assertFalse(await downloader._is_valid_cached_download(
                local_file.name, len(content), 100, 200
            ))

            db.get_file_md5.return_value = None
            self.assertFalse(await downloader._is_valid_cached_download(
                local_file.name, len(content), 100, 200
            ))

    async def test_dialog_floodwait_uses_full_server_delay(self):
        calls = 0

        async def get_dialogs(limit):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise FakeFloodWait(120)
            yield SimpleNamespace(chat=SimpleNamespace(id=42))

        client = SimpleNamespace(get_dialogs=get_dialogs)
        downloader = TelegramDownloader.__new__(TelegramDownloader)
        downloader.client = client
        downloader.rate_limiter = SimpleNamespace(acquire=AsyncMock())
        downloader._dialogs_cache = {}
        downloader._dialogs_cache_time = 0
        downloader._dialogs_cache_ttl = 300
        downloader.stats = {"dialogs_cache_hits": 0, "dialogs_cache_misses": 0}

        result = await downloader._get_dialogs(force=True)

        self.assertIn(42, result)
        self.assertEqual(calls, 2)
        self.sleep.assert_awaited_once_with(121)

    async def test_raw_forum_topics_retries_after_full_floodwait(self):
        db = SimpleNamespace(
            update_topics=AsyncMock(),
            get_topics=AsyncMock(return_value=[]),
        )
        topic = SimpleNamespace(id=777, title="Saved topic")
        client = SimpleNamespace(
            resolve_peer=AsyncMock(return_value="peer"),
            invoke=AsyncMock(side_effect=[FakeFloodWait(180), SimpleNamespace(topics=[topic])]),
        )
        downloader = TelegramDownloader.__new__(TelegramDownloader)
        downloader.client = client
        downloader.rate_limiter = SimpleNamespace(acquire=AsyncMock())
        downloader._get_db = AsyncMock(return_value=db)
        downloader.find_chat = AsyncMock(return_value=SimpleNamespace(id=42))
        downloader._topics_cache = {}
        downloader._topics_cache_time = {}
        downloader._topics_load_complete = {}

        result = await downloader.load_all_topics(42, force_refresh=True)

        self.assertEqual(result, {"777": "Saved topic"})
        self.assertTrue(downloader._topics_load_complete[42])
        self.assertEqual(client.invoke.await_count, 2)
        self.sleep.assert_awaited_once_with(181)
        db.update_topics.assert_awaited_once_with(42, {"777": "Saved topic"})

    async def test_topic_refresh_failure_preserves_database_cache_and_marks_incomplete(self):
        db = SimpleNamespace(
            update_topics=AsyncMock(),
            get_topics=AsyncMock(return_value=[
                {"topic_id": 777, "topic_name": "Saved topic"}
            ]),
        )
        client = SimpleNamespace(
            resolve_peer=AsyncMock(return_value="peer"),
            invoke=AsyncMock(side_effect=RuntimeError("temporary Telegram failure")),
        )
        downloader = TelegramDownloader.__new__(TelegramDownloader)
        downloader.client = client
        downloader.rate_limiter = SimpleNamespace(acquire=AsyncMock())
        downloader._get_db = AsyncMock(return_value=db)
        downloader.find_chat = AsyncMock(return_value=SimpleNamespace(id=42))
        downloader._topics_cache = {}
        downloader._topics_cache_time = {}
        downloader._topics_load_complete = {}

        result = await downloader.load_all_topics(42, force_refresh=True)

        self.assertEqual(result, {"777": "Saved topic"})
        self.assertFalse(downloader._topics_load_complete[42])
        db.update_topics.assert_not_awaited()

    async def test_incremental_scan_does_not_stop_at_existing_file_id(self):
        messages = [
            SimpleNamespace(id=30, photo=object(), video=None, audio=None, voice=None,
                            sticker=None, animation=None, video_note=None, document=None,
                            chat=SimpleNamespace(id=42)),
            SimpleNamespace(id=29, photo=object(), video=None, audio=None, voice=None,
                            sticker=None, animation=None, video_note=None, document=None,
                            chat=SimpleNamespace(id=42)),
            SimpleNamespace(id=28, photo=object(), video=None, audio=None, voice=None,
                            sticker=None, animation=None, video_note=None, document=None,
                            chat=SimpleNamespace(id=42)),
        ]
        async def history(*args, **kwargs):
            for message in messages:
                yield message
        downloader = TelegramDownloader.__new__(TelegramDownloader)
        downloader.find_chat = AsyncMock(return_value=SimpleNamespace(title="Test chat"))
        downloader.rate_limiter = SimpleNamespace(acquire=AsyncMock())
        downloader.client = SimpleNamespace(get_chat_history=history)
        downloader.get_topic_id_from_message = lambda message: 0
        result = await downloader._scan_chat(42, "incremental", existing_ids={30}, watermark=0)
        self.assertEqual([message.id for message in result], [30, 29, 28])
        self.assertEqual(downloader._scan_max_ids[42], 30)

    async def test_history_deduplicates_repeated_message_ids(self):
        message = SimpleNamespace(
            id=30, photo=object(), video=None, audio=None, voice=None,
            sticker=None, animation=None, video_note=None, document=None,
            chat=SimpleNamespace(id=42)
        )
        async def history(*args, **kwargs):
            yield message
            yield message
        downloader = TelegramDownloader.__new__(TelegramDownloader)
        downloader.find_chat = AsyncMock(return_value=SimpleNamespace(title="Test chat"))
        downloader.rate_limiter = SimpleNamespace(acquire=AsyncMock())
        downloader.client = SimpleNamespace(get_chat_history=history)
        downloader.get_topic_id_from_message = lambda item: 0
        result = await downloader._scan_chat(42, "full")
        self.assertEqual([item.id for item in result], [30])

    async def test_root_topic_message_with_media_uses_cached_topic_id(self):
        downloader = TelegramDownloader.__new__(TelegramDownloader)
        downloader._topics_cache = {42: {777: "Topic"}}
        message = SimpleNamespace(
            id=777, reply_to_top_message_id=None, reply_to_message_id=None,
            chat=SimpleNamespace(id=42)
        )
        self.assertEqual(downloader.get_topic_id_from_message(message), 777)

    async def test_history_pagination_rejects_repeated_pages(self):
        messages = [
            SimpleNamespace(
                id=message_id, photo=None, video=None, audio=None, voice=None,
                sticker=None, animation=None, video_note=None, document=None
            )
            for message_id in range(100, 0, -1)
        ]

        async def history(*args, **kwargs):
            for message in messages:
                yield message

        downloader = TelegramDownloader.__new__(TelegramDownloader)
        downloader.find_chat = AsyncMock(return_value=SimpleNamespace(title="Test chat"))
        downloader.rate_limiter = SimpleNamespace(acquire=AsyncMock())
        downloader.client = SimpleNamespace(get_chat_history=history)

        with self.assertRaisesRegex(RuntimeError, "pagination did not advance"):
            await downloader._scan_chat(42, mode="full")

    async def test_failed_topic_snapshot_does_not_delete_saved_topics_or_files(self):
        class FakeDB:
            def __init__(self):
                self.reconcile_args = None

            async def set_chat_name(self, chat_id, name):
                return None

            async def set_app_state(self, key, value):
                return None

            async def reconcile_full_scan_snapshot(
                self, chat_id, new_ids, topic_ids, topics_load_complete
            ):
                self.reconcile_args = (
                    chat_id, new_ids, topic_ids, topics_load_complete
                )
                return []

            async def recalculate_chat_file_stats(self, chat_id):
                return None

        downloader = TelegramDownloader.__new__(TelegramDownloader)
        downloader.get_chat = AsyncMock(return_value=SimpleNamespace(title='Test chat'))
        downloader.load_all_topics = AsyncMock(return_value={})
        downloader._topics_load_complete = {42: False}
        downloader._scan_max_ids = {42: 456}
        downloader._scan_chat = AsyncMock(return_value=[SimpleNamespace(id=456)])
        downloader._has_file = lambda message: True
        downloader._save_files_to_db = AsyncMock(return_value=0)
        db = FakeDB()

        await downloader.full_scan_chat(42, db)

        self.assertEqual(db.reconcile_args, (42, {456}, set(), False))


class BotApiFloodWaitTests(unittest.IsolatedAsyncioTestCase):
    async def test_menu_watcher_handles_timedelta_retry_after(self):
        uid = 987654322
        get_menu = AsyncMock(side_effect=["test-menu", ""])
        is_editing = AsyncMock(return_value=False)
        format_func = AsyncMock(
            side_effect=RetryAfter(timedelta(seconds=10))
        )
        with patch.object(_bot_state, "get_menu", get_menu), patch.object(
            _bot_state, "is_editing", is_editing
        ), patch.object(_bot_state, "_last_user_action", time.time()), patch(
            "telegram_bot.asyncio.sleep", new=AsyncMock()
        ) as sleep:
            await watch_menu(uid, None, "test-menu", format_func, lambda: None)

        sleep.assert_any_await(1.0)
        sleep.assert_any_await(15.0)
        format_func.assert_awaited_once()

    async def test_long_retry_after_is_persisted_without_truncation(self):
        class FakeDB:
            def __init__(self):
                self.saved = {}

            async def get_app_state(self, key, default=None):
                return self.saved.get(key, default)

            async def set_app_state(self, key, value):
                self.saved[key] = value

        db = FakeDB()
        control = FloodControl()
        before = time.time()
        retry = SimpleNamespace(retry_after=timedelta(hours=2))

        with patch("telegram_bot.get_db", new=AsyncMock(return_value=db)):
            await control.handle_retry_after(retry)

        deadline = db.saved[control.STATE_KEY]
        self.assertGreaterEqual(deadline, before + 7201)
        self.assertEqual(control._wait_until, deadline)

    async def test_uncertain_send_timeout_is_not_retried(self):
        class FakeLimiter:
            async def acquire(self):
                return None

        class FakeFlood:
            async def wait(self):
                return None

        class FakeBot:
            calls = 0

            async def send_message(self, **kwargs):
                self.calls += 1
                raise TimedOut("response timed out")

        bot = FakeBot()
        with patch("telegram_bot._user_limiter", FakeLimiter()), patch(
            "telegram_bot._flood", FakeFlood()
        ):
            result = await _telegram_request(
                bot, 1, "send", "test", None, None, "HTML", 10.0, True
            )

        self.assertEqual(result, 0)
        self.assertEqual(bot.calls, 1)

    async def test_uncertain_edit_network_error_can_be_retried(self):
        class FakeLimiter:
            async def acquire(self):
                return None

        class FakeFlood:
            async def wait(self):
                return None

        class FakeBot:
            calls = 0

            async def edit_message_text(self, **kwargs):
                self.calls += 1
                if self.calls == 1:
                    raise NetworkError("connection reset")
                return SimpleNamespace(message_id=55)

        bot = FakeBot()
        with patch("telegram_bot._user_limiter", FakeLimiter()), patch(
            "telegram_bot._flood", FakeFlood()
        ), patch("telegram_bot.asyncio.sleep", new=AsyncMock()):
            result = await _telegram_request(
                bot, 1, "edit", "test", 55, None, "HTML", 10.0, True
            )

        self.assertEqual(result, 55)
        self.assertEqual(bot.calls, 2)

    async def test_deleted_message_fallback_stores_replacement_message_id(self):
        class FakeLimiter:
            async def acquire(self):
                return None

        class FakeFlood:
            async def wait(self):
                return None

        class FakeBot:
            def __init__(self):
                self.edit_calls = 0
                self.send_calls = 0
            async def edit_message_text(self, **kwargs):
                self.edit_calls += 1
                raise request_globals["BadRequest"]("Message to edit not found")

            async def send_message(self, **kwargs):
                self.send_calls += 1
                return SimpleNamespace(message_id=88)

        bot = FakeBot()
        # Patch the exact globals used by the imported function objects. This
        # avoids resolving a second module object through a string patch target.
        request_globals = _telegram_request.__globals__
        self.assertIs(safe_edit.__globals__, request_globals)
        uid = 987654321
        await _bot_state.set_msg(uid, 55)
        try:
            with patch.dict(request_globals, {
                "_user_limiter": FakeLimiter(),
                "_watcher_limiter": FakeLimiter(),
                "_flood": FakeFlood(),
            }):
                result = await safe_edit(bot, uid, 55, "replacement")

            self.assertTrue(result)
            self.assertEqual(bot.edit_calls, 1)
            self.assertEqual(bot.send_calls, 1)
            self.assertEqual(await _bot_state.get_msg(uid), 88)
        finally:
            await _bot_state.pop_msg(uid)

    async def test_request_retries_after_retry_after_instead_of_dropping_long_wait(self):
        class FakeLimiter:
            async def acquire(self):
                return None

        class FakeFlood:
            def __init__(self):
                self.handled = []
                self.waits = 0

            async def handle_retry_after(self, error):
                self.handled.append(error)

            async def wait(self):
                self.waits += 1

        class FakeBot:
            def __init__(self):
                self.calls = 0

            async def send_message(self, **kwargs):
                self.calls += 1
                if self.calls == 1:
                    raise RetryAfter(3600)
                return SimpleNamespace(message_id=99)

        bot = FakeBot()
        flood = FakeFlood()
        with patch("telegram_bot._user_limiter", FakeLimiter()), patch(
            "telegram_bot._flood", flood
        ):
            result = await _telegram_request(
                bot, 1, "send", "test", None, None, "HTML", 10.0, True
            )

        self.assertEqual(result, 99)
        self.assertEqual(bot.calls, 2)
        self.assertEqual(len(flood.handled), 1)
        self.assertEqual(flood.waits, 5)  # cooldown checked before/after limiter and on retry

    async def test_concurrent_retry_after_persistence_keeps_latest_deadline(self):
        class FakeDB:
            def __init__(self):
                self.calls = 0
                self.values = []
                self.first_write_started = asyncio.Event()
                self.release_first_write = asyncio.Event()

            async def set_app_state(self, key, value):
                self.calls += 1
                if self.calls == 1:
                    self.first_write_started.set()
                    await self.release_first_write.wait()
                self.values.append(value)

        db = FakeDB()
        control = FloodControl()
        control._loaded = True

        with patch("telegram_bot.get_db", new=AsyncMock(return_value=db)):
            first = asyncio.create_task(
                control.handle_retry_after(SimpleNamespace(retry_after=10))
            )
            await asyncio.wait_for(db.first_write_started.wait(), timeout=1)
            second = asyncio.create_task(
                control.handle_retry_after(SimpleNamespace(retry_after=60))
            )
            await asyncio.sleep(0)
            self.assertFalse(second.done())

            db.release_first_write.set()
            await asyncio.gather(first, second)

        self.assertEqual(len(db.values), 2)
        self.assertEqual(db.values[-1], control._wait_until)
        self.assertGreater(db.values[-1], db.values[0])


class ScanProgressCleanupTests(unittest.IsolatedAsyncioTestCase):
    async def test_scan_only_failure_clears_stale_progress_and_propagates(self):
        downloader = TelegramDownloader.__new__(TelegramDownloader)
        downloader._shutdown = False
        downloader.full_scan_chat = AsyncMock(
            side_effect=RuntimeError("Telegram history unavailable")
        )
        db = type("FakeDB", (), {
            "get_chat_ids": AsyncMock(return_value=[42]),
            "get_chat_name": AsyncMock(return_value="Test chat"),
            "clear_scan_progress": AsyncMock(),
        })()

        with self.assertRaisesRegex(RuntimeError, "Telegram history unavailable"):
            await downloader.scan_all_chats(db, full=True)

        db.clear_scan_progress.assert_awaited_once()


if __name__ == "__main__":
    unittest.main()
