import unittest
from unittest.mock import AsyncMock
from types import SimpleNamespace

from main import ShutdownManager


class ShutdownManagerTests(unittest.IsolatedAsyncioTestCase):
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


if __name__ == "__main__":
    unittest.main()
