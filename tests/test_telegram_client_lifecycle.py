import asyncio
import unittest

from telegram_client import SimpleAdaptiveDownloader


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


if __name__ == "__main__":
    unittest.main()
