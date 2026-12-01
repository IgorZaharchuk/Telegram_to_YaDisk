import tempfile
import hashlib
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from yandex_uploader import ProgressReader, YandexUploader


class YandexMetadataSafetyTests(unittest.IsolatedAsyncioTestCase):
    async def test_progress_reader_awaits_async_callbacks(self):
        calls = []

        async def callback(current, total):
            calls.append((current, total))

        with tempfile.NamedTemporaryFile() as local_file:
            local_file.write(b"abcd")
            local_file.flush()
            with ProgressReader(local_file.name, callback, 4) as reader:
                self.assertEqual(reader.read(2), b"ab")
                self.assertEqual(reader.read(2), b"cd")
                await reader.drain()

        self.assertEqual(calls, [(2, 4), (4, 4)])

    async def test_failed_connection_closes_entered_client_context(self):
        class FakeClient:
            def __init__(self):
                self.closed = False

            async def __aenter__(self):
                return self

            async def get_disk_info(self):
                raise RuntimeError("temporary API failure")

            async def __aexit__(self, *args):
                self.closed = True

        client = FakeClient()
        uploader = YandexUploader.__new__(YandexUploader)
        uploader.token = "test-token"
        uploader.base_path = "/backup"
        uploader._folder_cache = set()
        uploader._in_context = False
        uploader.client = None

        with patch("yandex_uploader.yadisk.AsyncClient", return_value=client):
            result = await uploader.connect()

        self.assertFalse(result)
        self.assertTrue(client.closed)
        self.assertIsNone(uploader.client)
        self.assertFalse(uploader._in_context)

    async def test_transient_metadata_error_is_not_reported_as_missing(self):
        uploader = YandexUploader.__new__(YandexUploader)
        uploader.rate_limiter = SimpleNamespace(acquire=AsyncMock())
        uploader.client = SimpleNamespace(
            get_meta=AsyncMock(side_effect=RuntimeError("temporary network failure"))
        )

        with self.assertRaisesRegex(RuntimeError, "temporary network failure"):
            await uploader.file_exists("/backup/chat", "archive.zip")

    async def test_different_same_name_file_gets_deterministic_hash_suffix(self):
        uploader = YandexUploader.__new__(YandexUploader)
        uploader.stats = {
            "total_uploads": 0, "successful_uploads": 0,
            "failed_uploads": 0, "skipped_exists": 0, "total_bytes": 0,
        }
        uploader.check_space = AsyncMock(return_value=(True, 10_000_000, 10_000_000))
        uploader.ensure_path = AsyncMock(return_value=True)
        uploader._do_upload = AsyncMock()
        content = b"different content"
        local_md5 = hashlib.md5(content).hexdigest()

        with tempfile.NamedTemporaryFile(suffix=".zip") as local_file:
            local_file.write(content)
            local_file.flush()
            file_size = len(content)
            uploader.file_exists = AsyncMock(side_effect=[
                (True, file_size, "0" * 32),
                (False, 0, None),
                (True, file_size, local_md5),
            ])

            result = await uploader.upload(
                local_file.name, "/backup/chat", filename="archive.zip"
            )

        expected_name = f"archive__{local_md5[:12]}.zip"
        self.assertTrue(result.success)
        self.assertEqual(result.status, "uploaded")
        self.assertEqual(result.filename, expected_name)
        self.assertTrue(result.remote_path.endswith("/" + expected_name))
        uploader._do_upload.assert_awaited_once()
        self.assertTrue(uploader._do_upload.await_args.args[1].endswith("/" + expected_name))

    async def test_upload_skips_only_when_remote_md5_matches(self):
        uploader = YandexUploader.__new__(YandexUploader)
        uploader.stats = {
            "total_uploads": 0, "successful_uploads": 0,
            "failed_uploads": 0, "skipped_exists": 0, "total_bytes": 0,
        }
        uploader.check_space = AsyncMock(return_value=(True, 10_000_000, 10_000_000))
        uploader._do_upload = AsyncMock()
        content = b"same content"
        local_md5 = hashlib.md5(content).hexdigest()

        with tempfile.NamedTemporaryFile(suffix=".zip") as local_file:
            local_file.write(content)
            local_file.flush()
            uploader.file_exists = AsyncMock(return_value=(True, len(content), local_md5))
            result = await uploader.upload(
                local_file.name, "/backup/chat", filename="archive.zip"
            )

        self.assertTrue(result.success)
        self.assertEqual(result.status, "skipped")
        uploader._do_upload.assert_not_awaited()

    async def test_upload_does_not_overwrite_when_existence_check_failed(self):
        uploader = YandexUploader.__new__(YandexUploader)
        uploader.stats = {
            "total_uploads": 0, "successful_uploads": 0,
            "failed_uploads": 0, "skipped_exists": 0, "total_bytes": 0,
        }
        uploader.check_space = AsyncMock(return_value=(True, 10_000_000, 10_000_000))
        uploader.file_exists = AsyncMock(side_effect=RuntimeError("metadata unavailable"))
        uploader.ensure_path = AsyncMock(return_value=True)
        uploader._do_upload = AsyncMock()

        with tempfile.NamedTemporaryFile() as local_file:
            local_file.write(b"content")
            local_file.flush()

            with self.assertRaisesRegex(RuntimeError, "metadata unavailable"):
                await uploader.upload(
                    local_file.name, "/backup/chat", filename="archive.zip"
                )

        uploader._do_upload.assert_not_awaited()


if __name__ == "__main__":
    unittest.main()
