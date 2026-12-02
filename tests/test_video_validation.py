import asyncio
import unittest
from unittest.mock import AsyncMock, patch

from database import is_valid_video


class VideoValidationProcessTests(unittest.IsolatedAsyncioTestCase):
    def _process(self, communicate):
        process = unittest.mock.Mock()
        process.pid = 12345
        process.returncode = None
        process.communicate = AsyncMock(side_effect=communicate)
        process.wait = AsyncMock()
        process.kill = unittest.mock.Mock()
        return process

    async def test_valid_video_uses_ffprobe_and_returns_true(self):
        process = self._process([
            (
                b'{"streams":[{"codec_type":"video"}]}',
                b"",
            )
        ])
        process.returncode = 0

        with (
            patch("shutil.which", return_value="/usr/bin/ffprobe"),
            patch("database.asyncio.create_subprocess_exec", new=AsyncMock(return_value=process)) as spawn,
        ):
            self.assertTrue(await is_valid_video("/tmp/video.mp4"))

        spawn.assert_awaited_once()
        self.assertTrue(spawn.await_args.kwargs["start_new_session"])
        process.communicate.assert_awaited_once()

    async def test_ffprobe_timeout_kills_process_and_returns_false(self):
        process = self._process([
            asyncio.TimeoutError(),
            (b"", b""),
        ])

        with (
            patch("shutil.which", return_value="/usr/bin/ffprobe"),
            patch("database.asyncio.create_subprocess_exec", new=AsyncMock(return_value=process)),
            patch("database.os.killpg") as killpg,
        ):
            with patch("database.FFPROBE_TIMEOUT", 0.01):
                self.assertFalse(await is_valid_video("/tmp/video.mp4"))

        killpg.assert_called_once()
        process.communicate.assert_awaited()
        self.assertEqual(process.communicate.await_count, 2)

    async def test_cancellation_kills_ffprobe_and_propagates(self):
        process = self._process([
            asyncio.CancelledError(),
            (b"", b""),
        ])

        with (
            patch("shutil.which", return_value="/usr/bin/ffprobe"),
            patch("database.asyncio.create_subprocess_exec", new=AsyncMock(return_value=process)),
            patch("database.os.killpg") as killpg,
        ):
            with self.assertRaises(asyncio.CancelledError):
                await is_valid_video("/tmp/video.mp4")

        killpg.assert_called_once()
        self.assertEqual(process.communicate.await_count, 2)


if __name__ == "__main__":
    unittest.main()
