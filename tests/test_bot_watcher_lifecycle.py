import asyncio
import os
import unittest
from unittest.mock import AsyncMock, patch

# telegram_bot validates these values during import; tests never start polling.
os.environ.setdefault("BOT_TOKEN", "123456:test-token")
os.environ.setdefault("ALLOWED_USERS", "1")

from telegram_bot import MenuRenderer, _bot_state, _shutdown, schedule_manager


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


if __name__ == "__main__":
    unittest.main()
