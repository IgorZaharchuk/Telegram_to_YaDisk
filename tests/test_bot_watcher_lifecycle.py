import asyncio
import os
import signal
import unittest
from unittest.mock import AsyncMock, patch
from types import SimpleNamespace

# telegram_bot validates these values during import; tests never start polling.
os.environ.setdefault("BOT_TOKEN", "123456:test-token")
os.environ.setdefault("ALLOWED_USERS", "1")

from telegram_bot import MenuRenderer, _bot_state, _shutdown, schedule_manager, start, watch_scan_menu


class BotWatcherLifecycleTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await _bot_state.clear_watcher_tasks()

    async def asyncTearDown(self):
        await _bot_state.clear_watcher_tasks()

    async def test_rerender_cancels_previous_menu_watcher(self):
        uid = 1
        stopped = []

        async def fake_watch(*args, **kwargs):
            try:
                await asyncio.Event().wait()
            finally:
                stopped.append(True)

        with (
            patch("telegram_bot.safe_edit_or_send", new=AsyncMock(return_value=123)),
            patch("telegram_bot.get_db", new=AsyncMock(return_value=object())),
            patch("telegram_bot.watch_menu", new=fake_watch),
        ):
            first_renderer = MenuRenderer(object(), uid)
            first_renderer._render_main = AsyncMock(return_value=("menu", None))
            await first_renderer.render("main")
            first_task = await _bot_state.get_watcher_task(f"menu_{uid}")
            self.assertIsNotNone(first_task)
            await asyncio.sleep(0)

            second_renderer = MenuRenderer(object(), uid)
            second_renderer._render_main = AsyncMock(return_value=("menu", None))
            await second_renderer.render("main")
            second_task = await _bot_state.get_watcher_task(f"menu_{uid}")

            self.assertTrue(first_task.done())
            self.assertEqual(stopped, [True])
            self.assertIsNotNone(second_task)
            self.assertIsNot(first_task, second_task)

    async def test_clear_watcher_tasks_waits_for_cancellation(self):
        started = asyncio.Event()
        finished = asyncio.Event()
        blocked = asyncio.Event()

        async def watcher():
            started.set()
            try:
                await blocked.wait()
            finally:
                finished.set()

        task = asyncio.create_task(watcher())
        await _bot_state.set_watcher_task("menu_1", task)
        await asyncio.wait_for(started.wait(), timeout=1)

        await _bot_state.clear_watcher_tasks()

        self.assertTrue(task.done())
        self.assertTrue(finished.is_set())
        self.assertIsNone(await _bot_state.get_watcher_task("menu_1"))


    async def test_clear_background_tasks_cancels_and_awaits_tasks(self):
        started = asyncio.Event()
        finished = asyncio.Event()

        async def background():
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                finished.set()

        task = _bot_state.create_background_task(background(), name="test-background")
        await asyncio.wait_for(started.wait(), timeout=1)

        await _bot_state.clear_background_tasks()

        self.assertTrue(task.done())
        self.assertTrue(finished.is_set())
        self.assertNotIn(task, _bot_state._background_tasks)

    async def test_scan_menu_watcher_refreshes_chats_and_chat_manage(self):
        keyboard = SimpleNamespace(inline_keyboard=[])
        for menu_name in ("chats", "chat_manage"):
            uid = 1
            await _bot_state.set_menu(uid, menu_name)
            await _bot_state.set_msg(uid, 123)
            render = AsyncMock(side_effect=[
                ("🔄 Идёт сканирование", keyboard),
                ("✅ Сканирование завершено", keyboard),
            ])
            with (
                patch("telegram_bot.is_backup_running", side_effect=[True, False]),
                patch("telegram_bot.asyncio.sleep", new=AsyncMock()),
                patch("telegram_bot.safe_edit", new=AsyncMock()) as safe_edit,
            ):
                await watch_scan_menu(uid, object(), menu_name, render)

            self.assertEqual(render.await_count, 2)
            self.assertEqual(safe_edit.await_count, 2)
            await _bot_state.set_menu(uid, "")
            await _bot_state.pop_msg(uid)

    async def test_scan_menu_watcher_stops_after_navigation(self):
        uid = 1
        await _bot_state.set_menu(uid, "settings")
        render = AsyncMock()
        with (
            patch("telegram_bot.asyncio.sleep", new=AsyncMock()),
            patch("telegram_bot.safe_edit", new=AsyncMock()) as safe_edit,
        ):
            await watch_scan_menu(uid, object(), "chats", render)

        render.assert_not_awaited()
        safe_edit.assert_not_awaited()
        await _bot_state.set_menu(uid, "")

    async def test_scheduler_waits_for_graceful_shutdown_before_escalating(self):
        class FakeDB:
            async def is_auto_enabled(self):
                return True

            async def get_windows(self):
                return [{"start": "09:00", "end": "10:00"}]

            async def get_app_state(self, key, default=None):
                return True

            async def set_app_state(self, key, value):
                return None

            async def should_run_now(self):
                return False

        import telegram_bot
        identity = (4321, 123.5)
        telegram_bot._launched_this_window = True
        telegram_bot._launched_identity = identity
        _shutdown.clear()
        sleeps = []
        identity_checks = iter([identity, identity, None])

        async def fake_sleep(seconds):
            sleeps.append(seconds)
            if seconds == 60:
                _shutdown.set()

        try:
            with (
                patch("telegram_bot.get_db", new=AsyncMock(return_value=FakeDB())),
                patch("telegram_bot.signal_owned_main", return_value=True) as signal_main,
                patch("telegram_bot.get_owned_main_identity", side_effect=lambda *args: next(identity_checks)),
                patch("telegram_bot.asyncio.sleep", new=fake_sleep),
            ):
                await schedule_manager(object())
        finally:
            _shutdown.clear()
            telegram_bot._launched_this_window = False
            telegram_bot._launched_identity = None

        self.assertEqual(
            [call.args[2] for call in signal_main.call_args_list], [signal.SIGTERM]
        )
        self.assertEqual(
            signal_main.call_args_list[0].kwargs["expected_identity"], identity
        )
        self.assertEqual(sleeps, [1, 1, 60])

    async def test_scheduler_escalates_only_after_five_minute_grace_period(self):
        class FakeDB:
            async def is_auto_enabled(self):
                return True

            async def get_windows(self):
                return [{"start": "09:00", "end": "10:00"}]

            async def get_app_state(self, key, default=None):
                return True

            async def set_app_state(self, key, value):
                return None

            async def should_run_now(self):
                return False

        import telegram_bot
        identity = (4321, 123.5)
        telegram_bot._launched_this_window = True
        telegram_bot._launched_identity = identity
        _shutdown.clear()

        async def fake_sleep(seconds):
            if seconds == 60:
                _shutdown.set()

        try:
            with (
                patch("telegram_bot.get_db", new=AsyncMock(return_value=FakeDB())),
                patch("telegram_bot.signal_owned_main", return_value=True) as signal_main,
                patch("telegram_bot.get_owned_main_identity", return_value=identity),
                patch("telegram_bot.time.monotonic", side_effect=[0, 0, 301]),
                patch("telegram_bot.asyncio.sleep", new=fake_sleep),
            ):
                await schedule_manager(object())
        finally:
            _shutdown.clear()
            telegram_bot._launched_this_window = False
            telegram_bot._launched_identity = None

        self.assertEqual(
            [call.args[2] for call in signal_main.call_args_list],
            [signal.SIGTERM, signal.SIGKILL],
        )
        self.assertTrue(all(
            call.kwargs["expected_identity"] == identity
            for call in signal_main.call_args_list
        ))

    async def test_scheduler_backs_off_after_dependency_errors(self):
        calls = 0

        async def failing_get_db():
            nonlocal calls
            calls += 1
            if calls == 2:
                _shutdown.set()
            raise RuntimeError("database temporarily unavailable")

        _shutdown.clear()
        sleep = AsyncMock()
        try:
            with (
                patch("telegram_bot.get_db", new=failing_get_db),
                patch("telegram_bot.asyncio.sleep", new=sleep),
            ):
                await schedule_manager(object())
        finally:
            _shutdown.clear()

        self.assertEqual(calls, 2)
        self.assertEqual(sleep.await_count, 2)
        self.assertEqual([call.args for call in sleep.await_args_list], [(60,), (60,)])



    def test_visible_schedule_windows_filters_malformed_entries_and_preserves_indices(self):
        from telegram_bot import _visible_schedule_windows

        raw = [
            None,
            {"start": "09:00", "end": "10:00"},
            "broken",
            {"start": 11, "end": "12:00"},
            {"start": "13:00"},
            {"start": "14:00", "end": "15:00"},
        ]
        self.assertEqual(
            _visible_schedule_windows(raw),
            [
                {"index": 1, "start": "09:00", "end": "10:00"},
                {"index": 5, "start": "14:00", "end": "15:00"},
            ],
        )
        self.assertEqual(_visible_schedule_windows(None), [])
        self.assertEqual(_visible_schedule_windows({"start": "09:00", "end": "10:00"}), [])

    async def test_remove_window_menu_uses_original_persisted_indices(self):
        from telegram_bot import handle_remove_window

        raw_windows = [
            None,
            {"start": "09:00", "end": "10:00"},
            "broken",
            {"start": "13:00", "end": "14:00"},
        ]
        captured = {}

        async def capture_menu(*args, **kwargs):
            captured["markup"] = args[4]

        with (
            patch("telegram_bot.get_db", new=AsyncMock(return_value=object())),
            patch("telegram_bot.get_cached_bot_status", new=AsyncMock(return_value={"windows": raw_windows})),
            patch("telegram_bot.safe_edit_or_send", new=capture_menu),
        ):
            await handle_remove_window(1, object(), SimpleNamespace())

        buttons = captured["markup"].inline_keyboard
        self.assertEqual(
            [row[0].callback_data for row in buttons[:-1]],
            ["remove_window_idx:1", "remove_window_idx:3"],
        )

    async def test_windows_menu_ignores_malformed_entries(self):
        renderer = MenuRenderer(object(), 1)
        raw_windows = [None, {"start": "09:00", "end": "10:00"}, "broken"]
        with (
            patch("telegram_bot.get_db", new=AsyncMock(return_value=object())),
            patch("telegram_bot.get_cached_bot_status", new=AsyncMock(return_value={
                "windows": raw_windows, "auto_enabled": False
            })),
        ):
            text, markup = await renderer._render_windows()

        self.assertIn("09:00 – 10:00", text)
        self.assertNotIn("None", text)
        callbacks = [
            button.callback_data
            for row in markup.inline_keyboard
            for button in row
        ]
        self.assertIn("remove_window", callbacks)
        self.assertIn("clear_windows", callbacks)

    def test_window_time_parser_accepts_supported_formats(self):
        from telegram_bot import _parse_window_time_input

        self.assertEqual(_parse_window_time_input("9"), "09:00")
        self.assertEqual(_parse_window_time_input("9:30"), "09:30")
        self.assertEqual(_parse_window_time_input("9.30"), "09:30")
        self.assertEqual(_parse_window_time_input("23:59"), "23:59")

    def test_window_time_parser_rejects_malformed_and_out_of_range_values(self):
        from telegram_bot import _parse_window_time_input

        for value in ("9:30:45", "9..30", "9:3", "24:00", "12:60", "-1", "abc", "9x30"):
            with self.subTest(value=value):
                self.assertIsNone(_parse_window_time_input(value))

    def test_chat_identifier_parser_rejects_malformed_values(self):
        from application_service import ApplicationService

        normalize = ApplicationService.normalize_chat_identifier
        for value in ("--123", "---100123", "-", "12-3", "abc"):
            with self.subTest(value=value):
                self.assertIsNone(normalize(value))
        self.assertEqual(normalize("-1001234567890"), "-1001234567890")
        self.assertEqual(normalize("12345"), "12345")


    def test_panel_navigation_cancels_pending_text_input(self):
        from telegram_bot import _cancel_pending_text_input

        for state in ("add_chat", "add_window", "add_window_end"):
            with self.subTest(state=state):
                user_data = {
                    "state": state,
                    "window_start": "09:30",
                    "current_edit_id": 123,
                    "unrelated": "preserve",
                }
                self.assertTrue(_cancel_pending_text_input(user_data))
                self.assertNotIn("state", user_data)
                self.assertNotIn("window_start", user_data)
                self.assertNotIn("current_edit_id", user_data)
                self.assertEqual(user_data["unrelated"], "preserve")

    def test_panel_navigation_keeps_user_data_when_no_input_is_pending(self):
        from telegram_bot import _cancel_pending_text_input

        user_data = {"unrelated": "preserve"}
        self.assertFalse(_cancel_pending_text_input(user_data))
        self.assertEqual(user_data, {"unrelated": "preserve"})

    async def test_start_command_cancels_pending_text_input(self):
        user_data = {
            "state": "add_window_end",
            "window_start": "09:30",
            "current_edit_id": 123,
            "unrelated": "preserve",
        }
        update = SimpleNamespace(effective_user=SimpleNamespace(id=1))
        context = SimpleNamespace(user_data=user_data, bot=object())

        with (
            patch("telegram_bot._bot_state.cancel_watcher_task", new=AsyncMock()),
            patch("telegram_bot._bot_state.pop_msg", new=AsyncMock()),
            patch("telegram_bot.show_main", new=AsyncMock()) as show_main,
        ):
            await start(update, context)

        self.assertNotIn("state", user_data)
        self.assertNotIn("window_start", user_data)
        self.assertNotIn("current_edit_id", user_data)
        self.assertEqual(user_data["unrelated"], "preserve")
        show_main.assert_awaited_once_with(1, context.bot)

if __name__ == "__main__":
    unittest.main()
