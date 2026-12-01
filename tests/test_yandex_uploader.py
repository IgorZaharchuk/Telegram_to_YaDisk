import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock

from yandex_uploader import YandexUploader


class YandexMetadataSafetyTests(unittest.IsolatedAsyncioTestCase):
    async def test_transient_metadata_error_is_not_reported_as_missing(self):
        uploader = YandexUploader.__new__(YandexUploader)
        uploader.rate_limiter = SimpleNamespace(acquire=AsyncMock())
        uploader.client = SimpleNamespace(
            get_meta=AsyncMock(side_effect=RuntimeError("temporary network failure"))
        )

        with self.assertRaisesRegex(RuntimeError, "temporary network failure"):
            await uploader.file_exists("/backup/chat", "archive.zip")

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
