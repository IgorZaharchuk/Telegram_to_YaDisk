import asyncio
import tempfile
import hashlib
import unittest

import yadisk
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from yandex_uploader import PathSanitizer, ProgressReader, RateLimiter, YandexUploader
from queue_system import FileProcessor, QueueItem
from database import build_local_path, build_compressed_path


class YandexMetadataSafetyTests(unittest.IsolatedAsyncioTestCase):
    def test_invalid_rate_limiter_settings_are_rejected(self):
        for max_calls, period in ((0, 60), (-1, 60), (1, 0), (1, float("inf"))):
            with self.subTest(max_calls=max_calls, period=period):
                with self.assertRaises(ValueError):
                    RateLimiter(max_calls=max_calls, period=period)

    async def test_general_is_preserved_as_a_chat_or_file_name(self):
        self.assertEqual(
            PathSanitizer.build_path("/backup/chat", "general"),
            "/backup/chat/general",
        )
        uploader = YandexUploader.__new__(YandexUploader)
        uploader.base_path = "/backup"
        self.assertEqual(
            uploader.build_remote_path("general", "general"),
            "/backup/general",
        )

    async def test_root_base_path_does_not_add_duplicate_slash(self):
        self.assertEqual(
            PathSanitizer.build_path("/", "Chat", "Topic"),
            "/Chat/Topic",
        )
        self.assertEqual(PathSanitizer.build_path("/"), "/")

    async def test_general_topic_sentinel_still_maps_to_chat_root(self):
        uploader = YandexUploader.__new__(YandexUploader)
        uploader.base_path = "/backup"
        self.assertEqual(
            uploader.build_remote_path("Chat", "general"),
            "/backup/Chat",
        )

    async def test_local_paths_are_unique_per_message_id(self):
        first = build_local_path("downloads", "Chat", "Topic", "same.zip", 100)
        second = build_local_path("downloads", "Chat", "Topic", "same.zip", 200)
        first_compressed = build_compressed_path(
            "downloads", "Chat", "Topic", "same.zip", 100, 1
        )
        second_compressed = build_compressed_path(
            "downloads", "Chat", "Topic", "same.zip", 200, 1
        )
        other_chat = build_local_path(
            "downloads", "Chat", "Topic", "same.zip", 100, 2
        )

        self.assertNotEqual(first, second)
        self.assertNotEqual(first_compressed, second_compressed)
        self.assertNotEqual(first, other_chat)

    async def test_pending_item_migrates_legacy_shared_local_paths(self):
        processor = FileProcessor.__new__(FileProcessor)
        processor.qs = SimpleNamespace(download_dir="downloads")
        processor._get_names = AsyncMock(return_value=("Chat", "Topic"))
        processor.db = SimpleNamespace(
            get_file_size=AsyncMock(return_value=1234),
            set_file_md5=AsyncMock(),
            update_queue_item_paths=AsyncMock()
        )
        item = SimpleNamespace(
            local_path="downloads/Chat/Topic/same.zip",
            compressed_path="downloads/Chat/Topic/same_compressed.zip",
            filename="same.zip", chat_id=100, message_id=200,
            file_size=999, key="100:200"
        )

        migrated = await processor._ensure_message_scoped_paths(item)

        self.assertTrue(migrated)
        self.assertIn("100_Chat", item.local_path)
        self.assertTrue(item.local_path.endswith("200_same.zip"))
        self.assertEqual(item.file_size, 1234)
        processor.db.set_file_md5.assert_awaited_once_with(100, 200, None)
        processor.db.update_queue_item_paths.assert_awaited_once()

    async def test_same_name_remote_file_is_not_a_match_when_md5_differs(self):
        processor = FileProcessor.__new__(FileProcessor)
        processor.ya = SimpleNamespace(
            file_exists=AsyncMock(return_value=(True, 123, "remote-md5"))
        )
        processor.db = SimpleNamespace(
            get_file_md5=AsyncMock(return_value="local-md5"),
            get_remote_filename=AsyncMock(return_value=None),
            set_remote_filename=AsyncMock()
        )
        item = SimpleNamespace(
            remote_dir="/backup/chat", filename="same-name.zip",
            chat_id=1, message_id=2
        )

        exists, size, matches = await processor._remote_file_matches(item)

        self.assertTrue(exists)
        self.assertEqual(size, 123)
        self.assertFalse(matches)

    def test_local_md5_cache_reuses_only_unchanged_files(self):
        processor = FileProcessor.__new__(FileProcessor)
        with tempfile.NamedTemporaryFile() as file:
            file.write(b"first-content")
            file.flush()
            with patch("queue_system.calculate_md5", wraps=__import__("queue_system").calculate_md5) as calculate:
                first = processor._get_cached_md5(file.name)
                second = processor._get_cached_md5(file.name)
                self.assertEqual(first, second)
                calculate.assert_called_once_with(file.name)

                with open(file.name, "wb") as changed:
                    changed.write(b"other-content")
                third = processor._get_cached_md5(file.name)

                self.assertNotEqual(first, third)
                self.assertEqual(calculate.call_count, 2)

    async def test_same_name_remote_file_is_skipped_when_md5_matches(self):
        processor = FileProcessor.__new__(FileProcessor)
        processor.ya = SimpleNamespace(
            file_exists=AsyncMock(return_value=(True, 123, "same-md5"))
        )
        processor.db = SimpleNamespace(
            get_file_md5=AsyncMock(return_value="same-md5"),
            get_remote_filename=AsyncMock(return_value=None),
            set_remote_filename=AsyncMock()
        )
        item = SimpleNamespace(
            remote_dir="/backup/chat", filename="same-name.zip",
            chat_id=1, message_id=2
        )

        exists, size, matches = await processor._remote_file_matches(item)

        self.assertTrue(exists)
        self.assertEqual(size, 123)
        self.assertTrue(matches)

    async def test_manual_overwrite_requires_the_original_remote_directory(self):
        processor = FileProcessor.__new__(FileProcessor)
        processor.db = SimpleNamespace(
            get_remote_filename=AsyncMock(return_value="archive__abc.zip"),
            get_remote_dir=AsyncMock(return_value="/backup/old-chat/old-topic"),
        )
        item = SimpleNamespace(
            chat_id=10, message_id=20, metadata={"force_overwrite": True}
        )

        target = await processor._manual_overwrite_target(item)

        self.assertEqual(target, ("/backup/old-chat/old-topic", "archive__abc.zip"))

    async def test_manual_overwrite_without_saved_directory_is_not_forced(self):
        processor = FileProcessor.__new__(FileProcessor)
        processor.db = SimpleNamespace(
            get_remote_filename=AsyncMock(return_value="archive.zip"),
            get_remote_dir=AsyncMock(return_value=None),
        )
        item = SimpleNamespace(
            chat_id=10, message_id=20, metadata={"force_overwrite": True}
        )

        target = await processor._manual_overwrite_target(item)

        self.assertEqual(target, (None, None))

    async def test_progress_reader_seek_tracks_actual_file_position(self):
        with tempfile.NamedTemporaryFile() as local_file:
            local_file.write(b"abcdef")
            local_file.flush()
            with ProgressReader(local_file.name, None, 4) as reader:
                self.assertEqual(reader.seek(0, 2), 6)
                self.assertEqual(reader.tell(), 6)
                self.assertEqual(reader.seek(-2, 2), 4)
                self.assertEqual(reader.tell(), 4)
                self.assertEqual(reader.seek(-1, 1), 3)
                self.assertEqual(reader.tell(), 3)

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
        self.assertFalse(uploader._do_upload.await_args.kwargs["overwrite"])

    async def test_empty_hash_collision_candidates_are_overwritten(self):
        content = b"content"
        local_md5 = hashlib.md5(content).hexdigest()
        first_candidate = f"archive__{local_md5[:12]}.zip"
        full_candidate = f"archive__{local_md5}.zip"

        scenarios = (
            (
                "short-hash candidate",
                [(True, len(content), "0" * 32), (True, 0, None),
                 (True, len(content), local_md5)],
                first_candidate,
            ),
            (
                "full-hash candidate",
                [(True, len(content), "0" * 32),
                 (True, len(content), "1" * 32), (True, 0, None),
                 (True, len(content), local_md5)],
                full_candidate,
            ),
        )

        for label, responses, expected_name in scenarios:
            with self.subTest(candidate=label):
                uploader = YandexUploader.__new__(YandexUploader)
                uploader.stats = {
                    "total_uploads": 0, "successful_uploads": 0,
                    "failed_uploads": 0, "skipped_exists": 0, "total_bytes": 0,
                }
                uploader.check_space = AsyncMock(
                    return_value=(True, 10_000_000, 10_000_000)
                )
                uploader.ensure_path = AsyncMock(return_value=True)
                uploader._do_upload = AsyncMock()
                uploader.file_exists = AsyncMock(side_effect=responses)

                with tempfile.NamedTemporaryFile(suffix=".zip") as local_file:
                    local_file.write(content)
                    local_file.flush()
                    result = await uploader.upload(
                        local_file.name, "/backup/chat", filename="archive.zip"
                    )

                self.assertTrue(result.success)
                self.assertEqual(result.status, "uploaded")
                self.assertEqual(result.filename, expected_name)
                uploader._do_upload.assert_awaited_once()
                self.assertTrue(uploader._do_upload.await_args.kwargs["overwrite"])

    async def test_upload_calculates_md5_off_event_loop(self):
        uploader = YandexUploader.__new__(YandexUploader)
        uploader.stats = {
            "total_uploads": 0, "successful_uploads": 0,
            "failed_uploads": 0, "skipped_exists": 0, "total_bytes": 0,
        }
        uploader.check_space = AsyncMock(return_value=(True, 10_000_000, 10_000_000))
        uploader._do_upload = AsyncMock()
        expected_md5 = "a" * 32

        with tempfile.NamedTemporaryFile() as local_file:
            local_file.write(b"content")
            local_file.flush()
            uploader.file_exists = AsyncMock(
                return_value=(True, 7, expected_md5)
            )
            with patch(
                "yandex_uploader.asyncio.to_thread",
                new=AsyncMock(return_value=expected_md5),
            ) as to_thread:
                result = await uploader.upload(
                    local_file.name, "/backup/chat", filename="archive.zip"
                )

        self.assertTrue(result.success)
        self.assertEqual(result.status, "skipped")
        to_thread.assert_awaited_once()
        self.assertEqual(to_thread.await_args.args[0].__name__, "calculate_file_hash")
        self.assertEqual(to_thread.await_args.args[1], local_file.name)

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


    async def test_check_space_propagates_transient_api_errors(self):
        uploader = YandexUploader.__new__(YandexUploader)
        uploader._get_space = AsyncMock(
            side_effect=RuntimeError("temporary network failure")
        )

        with self.assertRaisesRegex(RuntimeError, "temporary network failure"):
            await uploader.check_space()

    async def test_ensure_path_propagates_transient_api_errors(self):
        class FakeClient:
            async def exists(self, path):
                raise RuntimeError("temporary directory API failure")

        uploader = YandexUploader.__new__(YandexUploader)
        uploader.client = FakeClient()
        uploader._folder_cache = set()
        uploader.rate_limiter = SimpleNamespace(acquire=AsyncMock())

        with self.assertRaisesRegex(RuntimeError, "temporary directory API failure"):
            await uploader.ensure_path("/backup/chat")

    async def test_upload_attempts_remote_transfer_only_once(self):
        uploader = YandexUploader.__new__(YandexUploader)
        uploader.semaphore = asyncio.Semaphore(1)
        uploader.rate_limiter = SimpleNamespace(acquire=AsyncMock())
        uploader.upload_timeout = 60
        uploader.client = SimpleNamespace(
            upload=AsyncMock(side_effect=RuntimeError("temporary upload failure"))
        )

        with tempfile.NamedTemporaryFile() as local_file:
            local_file.write(b"content")
            local_file.flush()

            with self.assertRaisesRegex(RuntimeError, "temporary upload failure"):
                await uploader._do_upload(local_file.name, "/backup/archive.zip")

        uploader.client.upload.assert_awaited_once()

    async def test_insufficient_disk_space_is_not_retryable(self):
        item = QueueItem(
            chat_id=1, message_id=2, filename="archive.zip",
            remote_dir="/backup"
        )

        self.assertFalse(
            item.is_retryable_error("Недостаточно места на Яндекс.Диске")
        )

    async def test_concurrent_directory_creation_is_treated_as_success(self):
        class FakeClient:
            def __init__(self):
                self.directories = set()

            async def exists(self, path):
                await asyncio.sleep(0)
                return path in self.directories

            async def mkdir(self, path):
                await asyncio.sleep(0)
                if path in self.directories:
                    raise yadisk.exceptions.DirectoryExistsError(
                        f"{path} already exists"
                    )
                self.directories.add(path)

        uploader = YandexUploader.__new__(YandexUploader)
        uploader.client = FakeClient()
        uploader._folder_cache = set()
        uploader.rate_limiter = SimpleNamespace(acquire=AsyncMock())

        results = await asyncio.gather(
            uploader.ensure_path("/backup/chat/topic"),
            uploader.ensure_path("/backup/chat/topic"),
        )

        self.assertEqual(results, [True, True])
        self.assertEqual(
            uploader.client.directories,
            {"/backup", "/backup/chat", "/backup/chat/topic"},
        )
        self.assertIn("/backup/chat/topic", uploader._folder_cache)


if __name__ == "__main__":
    unittest.main()
