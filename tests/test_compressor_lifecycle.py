import asyncio
import signal
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from compressor import Compressor, FFmpegRunner


class FFmpegCommandTests(unittest.TestCase):
    def test_x265_parameters_are_before_output_file(self):
        compressor = Compressor({
            "use_cpulimit": False,
            "low_priority": False,
            "video_threads": 2,
        })
        command = compressor._build_ffmpeg_cmd(
            "/tmp/input.mp4", "/tmp/output.mp4"
        )
        self.assertLess(
            command.index("-x265-params"),
            command.index("/tmp/output.mp4"),
        )


class CompressionToggleTests(unittest.IsolatedAsyncioTestCase):
    async def test_disabled_photo_compression_keeps_original(self):
        import tempfile

        compressor = Compressor({
            "photo_compression_enabled": False,
            "file_types": {"photo": [".jpg", ".heic"], "video": [".mp4"]},
        })
        compressor.compress_photo = AsyncMock()
        compressor.convert_heic = AsyncMock()

        for suffix in (".jpg", ".heic"):
            with tempfile.NamedTemporaryFile(suffix=suffix) as source:
                result = await compressor.compress(source.name)

            self.assertTrue(result.success)
            self.assertFalse(result.was_compressed)
            self.assertFalse(result.should_compress)
            self.assertEqual(result.compressed_path, source.name)

        compressor.compress_photo.assert_not_awaited()
        compressor.convert_heic.assert_not_awaited()

    async def test_disabled_video_compression_keeps_original(self):
        import tempfile

        compressor = Compressor({
            "video_compression_enabled": False,
            "file_types": {"photo": [".jpg"], "video": [".mp4"]},
        })
        compressor.compress_video = AsyncMock()

        with tempfile.NamedTemporaryFile(suffix=".mp4") as source:
            result = await compressor.compress(source.name)
            self.assertTrue(result.success)
            self.assertFalse(result.was_compressed)
            self.assertFalse(result.should_compress)
            self.assertEqual(result.compressed_path, source.name)

        compressor.compress_video.assert_not_awaited()


class FFmpegRunnerLifecycleTests(unittest.IsolatedAsyncioTestCase):
    async def test_stderr_diagnostics_keep_only_bounded_tail(self):
        runner = FFmpegRunner()
        stderr = asyncio.StreamReader()
        for number in range(250):
            stderr.feed_data(f"line-{number}\\n".encode())
        stderr.feed_eof()
        process = SimpleNamespace(
            pid=12345,
            stderr=stderr,
            returncode=0,
            wait=AsyncMock(return_value=0),
            communicate=AsyncMock(return_value=(b"", None)),
        )

        with patch(
            "compressor.asyncio.create_subprocess_exec",
            new=AsyncMock(return_value=process),
        ):
            returncode, diagnostic, stdout = await runner.run(
                ["ffmpeg"], "video.mp4", 10.0
            )

        lines = diagnostic.splitlines()
        self.assertEqual(returncode, 0)
        self.assertEqual(stdout, "")
        self.assertEqual(len(lines), 200)
        self.assertEqual(lines[0], "line-50")
        self.assertEqual(lines[-1], "line-249")

    async def test_process_created_after_shutdown_is_killed_and_rejected(self):
        runner = FFmpegRunner()
        runner.request_shutdown()
        process = SimpleNamespace(
            pid=12345,
            wait=AsyncMock(return_value=0),
            kill=Mock(),
        )

        with patch("compressor.os.killpg") as kill_group:
            with self.assertRaisesRegex(RuntimeError, "shutdown already requested"):
                await runner.add_process(process)

        if __import__("os").name == "posix":
            kill_group.assert_called_once_with(12345, signal.SIGKILL)
        else:
            process.kill.assert_called_once()
        process.wait.assert_awaited_once()
        self.assertEqual(runner._active_processes, {})

    async def test_run_does_not_spawn_process_after_shutdown(self):
        runner = FFmpegRunner()
        runner.request_shutdown()

        with patch("compressor.asyncio.create_subprocess_exec", new=AsyncMock()) as spawn:
            with self.assertRaisesRegex(RuntimeError, "shutdown already requested"):
                await runner.run(["ffmpeg"], "video.mp4", 10.0)
        spawn.assert_not_awaited()



    async def test_cancelled_registration_kills_untracked_process(self):
        runner = FFmpegRunner()
        process = SimpleNamespace(
            pid=12345,
            returncode=None,
            wait=AsyncMock(return_value=-signal.SIGKILL),
            kill=Mock(),
        )
        spawned = asyncio.Event()

        async def spawn(*args, **kwargs):
            spawned.set()
            return process

        await runner._lock.acquire()
        try:
            with (
                patch("compressor.asyncio.create_subprocess_exec", new=AsyncMock(side_effect=spawn)),
                patch("compressor.os.killpg") as kill_group,
            ):
                task = asyncio.create_task(
                    runner.run(["ffmpeg"], "video.mp4", 10.0)
                )
                await spawned.wait()
                await asyncio.sleep(0)
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task

            if __import__("os").name == "posix":
                kill_group.assert_called_once_with(12345, signal.SIGKILL)
            else:
                process.kill.assert_called_once()
            process.wait.assert_awaited_once()
            self.assertEqual(runner._active_processes, {})
        finally:
            runner._lock.release()

    async def test_cancelled_video_does_not_shutdown_shared_runner(self):
        import tempfile

        compressor = Compressor()
        compressor.ffmpeg = True
        compressor.analyze = AsyncMock(return_value=None)
        compressor._build_ffmpeg_cmd = Mock(return_value=["ffmpeg"])
        compressor._calculate_timeout = Mock(return_value=120)
        compressor._ffmpeg_runner.run = AsyncMock(
            side_effect=asyncio.CancelledError()
        )
        compressor._ffmpeg_runner.stop_all = AsyncMock()

        with tempfile.NamedTemporaryFile(suffix=".mp4") as source:
            with patch(
                "compressor.os.path.getsize",
                return_value=20 * 1024 * 1024,
            ):
                with self.assertRaises(asyncio.CancelledError):
                    await compressor.compress_video(source.name)

        compressor._ffmpeg_runner.stop_all.assert_not_awaited()
        self.assertFalse(compressor._ffmpeg_runner.shutdown_requested)


if __name__ == "__main__":
    unittest.main()
