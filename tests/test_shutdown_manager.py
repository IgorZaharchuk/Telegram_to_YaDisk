import asyncio
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch
from types import SimpleNamespace

import main as main_module
from main import PROJECT_DIR, ShutdownManager, resolve_log_file


class LogPathTests(unittest.TestCase):
    def test_relative_log_override_uses_project_directory(self):
        with patch.dict(os.environ, {"TG2YA_LOG_FILE": "custom/logs/backup.log"}):
            self.assertEqual(
                resolve_log_file(),
                Path(PROJECT_DIR) / "custom" / "logs" / "backup.log",
            )

    def test_absolute_log_override_is_preserved(self):
        with tempfile.TemporaryDirectory() as directory:
            configured = str(Path(directory) / "backup.log")
            with patch.dict(os.environ, {"TG2YA_LOG_FILE": configured}):
                self.assertEqual(resolve_log_file(), Path(configured))


class StartupPreparationFailureTests(unittest.IsolatedAsyncioTestCase):
    async def test_database_failure_after_connect_closes_services_and_pid(self):
        database = SimpleNamespace(
            get_download_dir=AsyncMock(side_effect=RuntimeError("database unavailable")),
            close=AsyncMock(),
        )
        telegram = SimpleNamespace(disconnect=AsyncMock())
        yandex = SimpleNamespace(disconnect=AsyncMock())
        compressor = SimpleNamespace()

        with (
            patch.object(main_module, "write_pid"),
            patch.object(main_module, "remove_pid") as remove_pid,
            patch.object(
                main_module, "_init_components",
                new=AsyncMock(return_value=(database, telegram, yandex, compressor)),
            ),
            patch.object(main_module, "_connect_services", new=AsyncMock(return_value=True)),
        ):
            with self.assertRaisesRegex(RuntimeError, "database unavailable"):
                await main_module.main_async()

        telegram.disconnect.assert_awaited_once()
        yandex.disconnect.assert_awaited_once()
        database.close.assert_awaited_once()
        remove_pid.assert_called_once_with()


class StartupCancellationTests(unittest.IsolatedAsyncioTestCase):
    async def test_cancel_during_yandex_retry_disconnects_telegram(self):
        telegram = SimpleNamespace(
            connect=AsyncMock(return_value=True),
            disconnect=AsyncMock(),
        )
        yandex = SimpleNamespace(connect=AsyncMock(return_value=False))
        backoff = SimpleNamespace(
            wait=AsyncMock(side_effect=asyncio.CancelledError),
            reset=Mock(),
        )

        with patch.object(main_module, "ExponentialBackoff", return_value=backoff):
            with self.assertRaises(asyncio.CancelledError):
                await main_module._connect_services(telegram, yandex)

        telegram.disconnect.assert_awaited_once()

    async def test_cancel_during_service_connection_closes_database_and_pid(self):
        database = SimpleNamespace(close=AsyncMock())
        telegram = SimpleNamespace()
        yandex = SimpleNamespace()
        compressor = SimpleNamespace()

        with (
            patch.object(main_module, "write_pid"),
            patch.object(main_module, "remove_pid") as remove_pid,
            patch.object(
                main_module, "_init_components",
                new=AsyncMock(return_value=(database, telegram, yandex, compressor)),
            ),
            patch.object(
                main_module, "_connect_services",
                new=AsyncMock(side_effect=asyncio.CancelledError),
            ),
        ):
            with self.assertRaises(asyncio.CancelledError):
                await main_module.main_async()

        database.close.assert_awaited_once()
        remove_pid.assert_called_once_with()


class StartupShutdownCancellationTests(unittest.IsolatedAsyncioTestCase):
    async def test_cancel_while_joining_startup_shutdown_still_closes_database_and_pid(self):
        entered = asyncio.Event()
        release = asyncio.Event()

        async def slow_stop():
            entered.set()
            await release.wait()

        manager = ShutdownManager()
        await manager.request("signal_during_startup")

        database = SimpleNamespace(
            get_download_dir=AsyncMock(return_value="/tmp/tg2ya-test-downloads"),
            checkpoint=AsyncMock(),
            close=AsyncMock(),
        )
        telegram = SimpleNamespace(connect=AsyncMock(return_value=True), disconnect=AsyncMock())
        yandex = SimpleNamespace(connect=AsyncMock(return_value=True), disconnect=AsyncMock())
        compressor = SimpleNamespace(shutdown=AsyncMock())
        queue = SimpleNamespace(
            set_shutdown_manager=lambda _manager: None,
            stop=slow_stop,
        )

        with (
            patch.object(main_module, "shutdown", manager),
            patch.object(main_module, "write_pid"),
            patch.object(main_module, "remove_pid") as remove_pid,
            patch.object(
                main_module, "_init_components",
                new=AsyncMock(return_value=(database, telegram, yandex, compressor)),
            ),
            patch.object(main_module, "_connect_services", new=AsyncMock(return_value=True)),
            patch.object(main_module, "QueueSystem", return_value=queue),
        ):
            task = asyncio.create_task(main_module.main_async())
            await entered.wait()
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

        database.checkpoint.assert_awaited_once()
        database.close.assert_awaited_once()
        remove_pid.assert_called_once_with()

        release.set()
        await manager._shutdown_task
        telegram.disconnect.assert_awaited_once()
        yandex.disconnect.assert_awaited_once()


class ShutdownManagerTests(unittest.IsolatedAsyncioTestCase):
    async def test_shutdown_requested_before_components_is_deferred(self):
        queue = SimpleNamespace(stop=AsyncMock())
        compressor = SimpleNamespace(shutdown=AsyncMock())
        telegram = SimpleNamespace(disconnect=AsyncMock())
        yandex = SimpleNamespace(disconnect=AsyncMock())

        manager = ShutdownManager()
        await manager.request("signal_during_startup")

        self.assertTrue(manager.is_requested())
        self.assertFalse(manager._shutting_down)

        manager.set_components(
            queue_system=queue,
            comp=compressor,
            tg=telegram,
            ya=yandex,
        )
        await manager.request("complete_startup_shutdown")

        queue.stop.assert_awaited_once()
        compressor.shutdown.assert_awaited_once()
        telegram.disconnect.assert_awaited_once()
        yandex.disconnect.assert_awaited_once()
        self.assertTrue(manager._shutting_down)

    async def test_concurrent_shutdown_request_waits_for_cleanup(self):
        entered = asyncio.Event()
        release = asyncio.Event()

        async def slow_stop():
            entered.set()
            await release.wait()

        queue = SimpleNamespace(stop=slow_stop)
        manager = ShutdownManager()
        manager.set_components(queue_system=queue)

        first = asyncio.create_task(manager.request("first"))
        await entered.wait()
        second = asyncio.create_task(manager.request("second"))
        await asyncio.sleep(0)
        self.assertFalse(second.done())

        release.set()
        await asyncio.gather(first, second)
        self.assertTrue(second.done())

    async def test_request_after_signal_flag_is_set_still_joins_cleanup(self):
        entered = asyncio.Event()
        release = asyncio.Event()

        async def slow_stop():
            entered.set()
            await release.wait()

        manager = ShutdownManager()
        manager.set_components(queue_system=SimpleNamespace(stop=slow_stop))

        signal_task = asyncio.create_task(manager.request("signal"))
        await entered.wait()
        self.assertTrue(manager.is_requested())

        main_cleanup_task = asyncio.create_task(manager.request("main_finally"))
        await asyncio.sleep(0)
        self.assertFalse(main_cleanup_task.done())

        release.set()
        await asyncio.gather(signal_task, main_cleanup_task)
        self.assertTrue(main_cleanup_task.done())

    async def test_cancelling_requester_does_not_cancel_shutdown_cleanup(self):
        entered = asyncio.Event()
        release = asyncio.Event()

        async def slow_stop():
            entered.set()
            await release.wait()

        queue = SimpleNamespace(stop=slow_stop)
        telegram = SimpleNamespace(disconnect=AsyncMock())
        yandex = SimpleNamespace(disconnect=AsyncMock())
        manager = ShutdownManager()
        manager.set_components(queue_system=queue, tg=telegram, ya=yandex)

        requester = asyncio.create_task(manager.request("signal"))
        await entered.wait()
        requester.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await requester

        # The internal cleanup survives cancellation of its first waiter.
        self.assertFalse(manager._shutdown_task.done())
        release.set()
        await manager.request("join_cleanup")

        telegram.disconnect.assert_awaited_once()
        yandex.disconnect.assert_awaited_once()
        self.assertTrue(manager._complete_event.is_set())

    async def test_component_failure_does_not_skip_remaining_cleanup(self):
        queue = SimpleNamespace(stop=AsyncMock(side_effect=RuntimeError("pool failure")))
        compressor = SimpleNamespace(shutdown=AsyncMock())
        telegram = SimpleNamespace(disconnect=AsyncMock())
        yandex = SimpleNamespace(disconnect=AsyncMock())

        manager = ShutdownManager()
        manager.set_components(
            queue_system=queue,
            comp=compressor,
            tg=telegram,
            ya=yandex,
        )

        await manager.request("test")

        queue.stop.assert_awaited_once()
        compressor.shutdown.assert_awaited_once()
        telegram.disconnect.assert_awaited_once()
        yandex.disconnect.assert_awaited_once()
        self.assertTrue(manager.is_requested())

        # Repeated signals/cleanup requests must not run component shutdown twice.
        await manager.request("second request")
        queue.stop.assert_awaited_once()
        compressor.shutdown.assert_awaited_once()
        telegram.disconnect.assert_awaited_once()
        yandex.disconnect.assert_awaited_once()


    async def test_partial_component_initialization_closes_database(self):
        database = SimpleNamespace(
            get_download_dir=AsyncMock(side_effect=RuntimeError("settings read failed")),
            close=AsyncMock(),
        )
        with (
            patch.dict(os.environ, {
                "API_ID": "12345",
                "API_HASH": "api-hash",
                "YA_DISK_TOKEN": "disk-token",
            }),
            patch.object(main_module, "get_db", new=AsyncMock(return_value=database)),
        ):
            with self.assertRaisesRegex(RuntimeError, "settings read failed"):
                await main_module._init_components()

        database.close.assert_awaited_once()

    async def test_component_initialization_failure_removes_pid_registration(self):
        with (
            patch.object(main_module, "write_pid"),
            patch.object(main_module, "remove_pid") as remove_pid,
            patch.object(
                main_module, "_init_components",
                new=AsyncMock(side_effect=RuntimeError("initialization failed")),
            ),
        ):
            with self.assertRaisesRegex(RuntimeError, "initialization failed"):
                await main_module.main_async()

        remove_pid.assert_called_once_with()


if __name__ == "__main__":
    unittest.main()
