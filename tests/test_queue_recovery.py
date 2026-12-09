import asyncio
import sqlite3
import time
import unittest
from unittest.mock import AsyncMock

from database import STATE_SELECTED
from queue_system import FileProcessor, FileStatus, ProgressThrottle, QueueItem, QueueSystem



class ProgressThrottleTests(unittest.TestCase):
    def test_first_update_and_five_percent_threshold(self):
        throttle = ProgressThrottle()
        self.assertTrue(throttle.should_update(0, now=10.0))
        self.assertFalse(throttle.should_update(4.9, now=10.5))
        self.assertTrue(throttle.should_update(5.0, now=10.9))

    def test_final_progress_is_reported_once(self):
        throttle = ProgressThrottle()
        self.assertTrue(throttle.should_update(95, now=20.0))
        self.assertTrue(throttle.should_update(99, now=20.1))
        self.assertFalse(throttle.should_update(99, now=20.2))
        self.assertFalse(throttle.should_update(100, now=20.3))

class AsyncCursor:
    def __init__(self, cursor=None, rows=None):
        self.cursor = cursor
        self.rows = rows

    async def fetchone(self):
        return self.cursor.fetchone() if self.cursor is not None else None

    async def fetchall(self):
        return self.rows if self.rows is not None else (
            self.cursor.fetchall() if self.cursor is not None else []
        )


class AsyncConnection:
    def __init__(self, connection):
        self.connection = connection

    async def execute(self, sql, params=()):
        return AsyncCursor(self.connection.execute(sql, params))


class QueueSelectionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.connection = sqlite3.connect(":memory:")
        self.connection.row_factory = sqlite3.Row
        self.connection.executescript(
            """
            CREATE TABLE queue_items (
                key TEXT PRIMARY KEY,
                status TEXT NOT NULL,
                file_type TEXT,
                created_at REAL
            );
            CREATE TABLE queue_processing (
                key TEXT PRIMARY KEY,
                worker_id TEXT,
                worker_type TEXT,
                started_at REAL,
                updated_at REAL
            );
            CREATE TABLE queue_retry (
                key TEXT PRIMARY KEY,
                retry_at REAL
            );
            CREATE TABLE active_progress (key TEXT PRIMARY KEY);
            """
        )
        self.db = type("FakeDB", (), {})()

        async def with_transaction(operation):
            return await operation(AsyncConnection(self.connection))

        async def claim_next_queue_item(status, worker_id, worker_type, file_type=None):
            cursor = await AsyncConnection(self.connection).execute(
                """INSERT OR IGNORE INTO queue_processing
                       (key, worker_id, worker_type, started_at, updated_at)
                   SELECT key, ?, ?, ?, ?
                   FROM queue_items
                   WHERE status = ?
                     AND (? IS NULL OR file_type = ?)
                     AND key NOT IN (SELECT key FROM queue_processing)
                     AND COALESCE(
                         (SELECT retry_at FROM queue_retry WHERE queue_retry.key = queue_items.key),
                         0
                     ) <= ?
                   ORDER BY created_at LIMIT 1 RETURNING key""",
                (worker_id, worker_type, time.time(), time.time(),
                 status, file_type, file_type, time.time())
            )
            row = await cursor.fetchone()
            self.connection.commit()
            return row['key'] if row else None

        self.db.claim_next_queue_item = AsyncMock(side_effect=claim_next_queue_item)
        self.db.release_queue_claim = AsyncMock()
        self.queue = QueueSystem.__new__(QueueSystem)
        self.queue.db = self.db

        async def load_item(key):
            return key

        self.queue._load_item = load_item

    async def asyncTearDown(self):
        self.connection.close()

    async def get_connection(self):
        return AsyncConnection(self.connection)

    async def test_delayed_retry_is_not_claimed_early(self):
        now = time.time()
        self.connection.execute(
            "INSERT INTO queue_items VALUES (?, ?, ?, ?)",
            ("delayed", FileStatus.PENDING_CHECK.value, "video", now - 20),
        )
        self.connection.execute(
            "INSERT INTO queue_items VALUES (?, ?, ?, ?)",
            ("ready", FileStatus.PENDING_CHECK.value, "video", now - 10),
        )
        self.connection.execute(
            "INSERT INTO queue_retry VALUES (?, ?)", ("delayed", now + 300)
        )

        selected = await self.queue._get_next_atomic(
            FileStatus.PENDING_CHECK, "worker-1", "check"
        )

        self.assertEqual(selected, "ready")

    async def test_missing_queue_item_releases_its_claim(self):
        now = time.time()
        self.connection.execute(
            "INSERT INTO queue_items VALUES (?, ?, ?, ?)",
            ("vanished", FileStatus.PENDING_CHECK.value, "video", now),
        )
        self.queue._load_item = AsyncMock(return_value=None)

        result = await self.queue._get_next_atomic(
            FileStatus.PENDING_CHECK, "worker-1", "check"
        )

        self.assertIsNone(result)
        self.db.release_queue_claim.assert_awaited_once_with("vanished", "worker-1")

    async def test_failed_item_load_releases_claim(self):
        now = time.time()
        self.connection.execute(
            "INSERT INTO queue_items VALUES (?, ?, ?, ?)",
            ("broken", FileStatus.PENDING_CHECK.value, "video", now),
        )
        self.queue._load_item = AsyncMock(side_effect=RuntimeError("invalid queue item"))

        with self.assertRaisesRegex(RuntimeError, "invalid queue item"):
            await self.queue._get_next_atomic(
                FileStatus.PENDING_CHECK, "worker-1", "check"
            )

        self.db.release_queue_claim.assert_awaited_once_with("broken", "worker-1")

    async def test_cancelled_item_load_releases_claim(self):
        now = time.time()
        self.connection.execute(
            "INSERT INTO queue_items VALUES (?, ?, ?, ?)",
            ("claimed", FileStatus.PENDING_CHECK.value, "video", now),
        )

        async def cancel_load(key):
            raise asyncio.CancelledError

        async def release_queue_claim(key, worker_id):
            row = self.connection.execute(
                "SELECT worker_id FROM queue_processing WHERE key = ?", (key,)
            ).fetchone()
            if not row or row["worker_id"] != worker_id:
                return False
            self.connection.execute("DELETE FROM active_progress WHERE key = ?", (key,))
            self.connection.execute(
                "DELETE FROM queue_processing WHERE key = ? AND worker_id = ?",
                (key, worker_id),
            )
            return True

        self.connection.execute("INSERT INTO active_progress VALUES ('claimed')")
        self.queue._load_item = cancel_load
        self.db.release_queue_claim = AsyncMock(side_effect=release_queue_claim)

        with self.assertRaises(asyncio.CancelledError):
            await self.queue._get_next_atomic(
                FileStatus.PENDING_CHECK, "worker-1", "check"
            )

        self.db.release_queue_claim.assert_awaited_once_with("claimed", "worker-1")
        for table in ("queue_processing", "active_progress"):
            remaining = self.connection.execute(
                f"SELECT COUNT(*) FROM {table} WHERE key = ?", ("claimed",)
            ).fetchone()[0]
            self.assertEqual(remaining, 0)

    async def test_queue_returns_empty_when_only_delayed_retry_exists(self):
        now = time.time()
        self.connection.execute(
            "INSERT INTO queue_items VALUES (?, ?, ?, ?)",
            ("delayed", FileStatus.PENDING_CHECK.value, "video", now - 20),
        )
        self.connection.execute(
            "INSERT INTO queue_retry VALUES (?, ?)", ("delayed", now + 300)
        )

        selected = await self.queue._get_next_atomic(
            FileStatus.PENDING_CHECK, "worker-1", "check"
        )

        self.assertIsNone(selected)


class QueueDeselectionTests(unittest.IsolatedAsyncioTestCase):
    async def test_unselected_item_is_completed_without_processing(self):
        processor = FileProcessor.__new__(FileProcessor)
        processor.db = type("FakeDB", (), {
            "discard_queue_item_if_unselected": AsyncMock(return_value=True)
        })()
        item = QueueItem(
            chat_id=123, message_id=456, filename="file.mp4",
            remote_dir="/backup/chat", status=FileStatus.PENDING_DOWNLOAD
        )

        discarded = await processor._discard_if_unselected(item, "worker-1")

        self.assertTrue(discarded)
        processor.db.discard_queue_item_if_unselected.assert_awaited_once_with(
            item.chat_id, item.message_id, item.key, "worker-1"
        )

    async def test_each_processing_stage_discards_unselected_items(self):
        processor = FileProcessor.__new__(FileProcessor)
        processor.db = type("FakeDB", (), {
            "discard_queue_item_if_unselected": AsyncMock(return_value=True)
        })()
        processor.tg = AsyncMock()
        processor.ya = AsyncMock()
        processor.comp = AsyncMock()
        item = QueueItem(
            chat_id=123, message_id=456, filename="file.mp4",
            remote_dir="/backup/chat", status=FileStatus.PENDING_DOWNLOAD
        )

        for stage in (processor.check, processor.download, processor.compress, processor.upload):
            self.assertFalse(await stage(item, "worker-1"))

        self.assertEqual(processor.db.discard_queue_item_if_unselected.await_count, 4)
        processor.tg.download.assert_not_awaited()
        processor.ya.upload.assert_not_awaited()
        processor.comp.compress.assert_not_awaited()

    async def test_selected_item_remains_eligible_for_processing(self):
        processor = FileProcessor.__new__(FileProcessor)
        processor.db = type("FakeDB", (), {
            "discard_queue_item_if_unselected": AsyncMock(return_value=False)
        })()
        item = QueueItem(
            chat_id=123, message_id=456, filename="file.mp4",
            remote_dir="/backup/chat", status=FileStatus.PENDING_DOWNLOAD
        )

        discarded = await processor._discard_if_unselected(item, "worker-1")

        self.assertFalse(discarded)
        processor.db.discard_queue_item_if_unselected.assert_awaited_once_with(
            item.chat_id, item.message_id, item.key, "worker-1"
        )


class QueueStartupTests(unittest.IsolatedAsyncioTestCase):
    async def test_selected_processing_does_not_start_after_shutdown_request(self):
        queue = QueueSystem.__new__(QueueSystem)
        queue.running = False
        queue.db = type("FakeDB", (), {
            "ensure_loaded": AsyncMock(),
            "get_chat_ids": AsyncMock(return_value=[123]),
            "get_all_stats": AsyncMock(return_value={"selected_files": 5}),
            "set_app_state": AsyncMock(),
        })()
        queue._shutdown_manager = type(
            "ShutdownState", (), {"is_requested": lambda self: True}
        )()
        queue.start = AsyncMock()

        result = await queue.process_selected_files()

        self.assertEqual(result, 0)
        queue.start.assert_not_awaited()
        queue.db.get_chat_ids.assert_not_awaited()

    async def test_start_aborts_if_stop_arrives_during_recovery(self):
        queue = QueueSystem.__new__(QueueSystem)
        queue.running = False
        queue.pools = {}
        queue._monitor_task = None
        queue.db = type("FakeDB", (), {
            "clear_processing": AsyncMock(),
            "set_app_state": AsyncMock(),
            "get_queue_settings": AsyncMock(return_value={}),
        })()

        async def stop_during_recovery():
            queue.running = False

        queue._recover_from_crash = AsyncMock(side_effect=stop_during_recovery)

        await queue.start()

        self.assertFalse(queue.running)
        self.assertEqual(queue.pools, {})
        queue.db.clear_processing.assert_not_awaited()

    async def test_start_resets_running_when_recovery_fails(self):
        queue = QueueSystem.__new__(QueueSystem)
        queue.running = False
        queue._recover_from_crash = AsyncMock(
            side_effect=RuntimeError("database unavailable")
        )

        with self.assertRaisesRegex(RuntimeError, "database unavailable"):
            await queue.start()

        self.assertFalse(queue.running)


class QueueFailureTests(unittest.IsolatedAsyncioTestCase):
    async def test_fail_item_persists_retry_schedule_transactionally(self):
        class FakeDB:
            def __init__(self):
                self.args = None

            async def fail_queue_item(self, **kwargs):
                self.args = kwargs
                return "retry"

        queue = QueueSystem.__new__(QueueSystem)
        queue.db = FakeDB()
        queue.session_errors = 0
        item = QueueItem(
            chat_id=123, message_id=456, filename="archive.zip",
            remote_dir="/backup/chat", status=FileStatus.PENDING_DOWNLOAD
        )

        await queue._fail_item(item, "temporary network failure", "worker-1")

        self.assertEqual(item.attempts, 1)
        self.assertEqual(item.status, FileStatus.PENDING_CHECK)
        self.assertEqual(item.last_error, "temporary network failure")
        self.assertEqual(queue.db.args["worker_id"], "worker-1")
        self.assertEqual(queue.db.args["status"], FileStatus.PENDING_CHECK.value)
        self.assertEqual(queue.db.args["attempts"], 1)
        self.assertEqual(queue.db.args["retry_delay"], 5)

    async def test_transient_network_failure_keeps_retrying_after_max_attempts(self):
        class FakeDB:
            def __init__(self):
                self.args = None

            async def fail_queue_item(self, **kwargs):
                self.args = kwargs
                return "retry"

        queue = QueueSystem.__new__(QueueSystem)
        queue.db = FakeDB()
        queue.session_errors = 0
        item = QueueItem(
            chat_id=123, message_id=457, filename="archive.zip",
            remote_dir="/backup/chat", status=FileStatus.PENDING_DOWNLOAD,
            attempts=3
        )

        await queue._fail_item(item, ConnectionError("connection reset"), "worker-1")

        self.assertEqual(item.attempts, 4)
        self.assertEqual(item.status, FileStatus.PENDING_CHECK)
        self.assertEqual(queue.db.args["attempts"], 4)
        self.assertEqual(queue.db.args["retry_delay"], 40)

    async def test_http_server_errors_are_transient(self):
        class HttpError(Exception):
            status_code = 503

        item = QueueItem(
            chat_id=123, message_id=460, filename="archive.zip",
            remote_dir="/backup/chat"
        )
        self.assertTrue(item.is_transient_error(HttpError("upstream failure")))
        self.assertFalse(item.is_transient_error(RuntimeError("invalid media metadata")))

    async def test_non_network_retryable_error_still_obeys_attempt_limit(self):
        class FakeDB:
            def __init__(self):
                self.args = None

            async def fail_queue_item(self, **kwargs):
                self.args = kwargs
                return "failed"

        queue = QueueSystem.__new__(QueueSystem)
        queue.db = FakeDB()
        queue.session_errors = 0
        item = QueueItem(
            chat_id=123, message_id=458, filename="archive.zip",
            remote_dir="/backup/chat", status=FileStatus.PENDING_DOWNLOAD,
            attempts=2
        )

        await queue._fail_item(item, "temporary processing issue", "worker-1")

        self.assertEqual(item.attempts, 3)
        self.assertEqual(item.status, FileStatus.FAILED)
        self.assertIsNone(queue.db.args["retry_delay"])

    async def test_transient_retry_delay_is_capped_at_fifteen_minutes(self):
        item = QueueItem(
            chat_id=123, message_id=459, filename="archive.zip",
            remote_dir="/backup/chat", attempts=20
        )
        self.assertEqual(item.get_retry_delay(), 900)

    async def test_fail_item_preserves_deselection_during_processing(self):
        class FakeDB:
            async def fail_queue_item(self, **kwargs):
                return "deselected"

        queue = QueueSystem.__new__(QueueSystem)
        queue.db = FakeDB()
        queue.session_errors = 0
        item = QueueItem(
            chat_id=123, message_id=456, filename="archive.zip",
            remote_dir="/backup/chat", status=FileStatus.PENDING_DOWNLOAD
        )

        await queue._fail_item(item, "temporary network failure", "worker-1")

        self.assertEqual(item.attempts, 0)
        self.assertEqual(item.status, FileStatus.PENDING_DOWNLOAD)
        self.assertEqual(queue.session_errors, 0)

    async def test_fail_item_does_not_change_item_after_ownership_lost(self):
        class FakeDB:
            async def fail_queue_item(self, **kwargs):
                return "ignored"

        queue = QueueSystem.__new__(QueueSystem)
        queue.db = FakeDB()
        queue.session_errors = 0
        item = QueueItem(
            chat_id=123, message_id=456, filename="archive.zip",
            remote_dir="/backup/chat", status=FileStatus.PENDING_DOWNLOAD
        )

        await queue._fail_item(item, "temporary network failure", "worker-1")

        self.assertEqual(item.attempts, 0)
        self.assertEqual(item.status, FileStatus.PENDING_DOWNLOAD)
        self.assertEqual(queue.session_errors, 0)


class CrashRecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def test_recovery_logs_results_returned_by_database_manager(self):
        class FakeDB:
            def __init__(self):
                self.stuck_before = None

            async def recover_stuck_queue_items(self, stuck_before):
                self.stuck_before = stuck_before
                return {
                    'stuck_count': 1,
                    'orphan_processing': 2,
                    'orphan_progress': 3,
                    'recovered': [
                        ('file.mp4', FileStatus.PENDING_UPLOAD.value,
                         FileStatus.PENDING_COMPRESS.value)
                    ],
                }

        queue = QueueSystem.__new__(QueueSystem)
        queue.db = FakeDB()

        await queue._recover_from_crash()

        self.assertIsNotNone(queue.db.stuck_before)
        self.assertLess(queue.db.stuck_before, time.time())


class CancelledClaimTests(unittest.IsolatedAsyncioTestCase):
    async def test_unexpected_worker_exception_is_recorded_and_claim_is_released(self):
        queue = QueueSystem.__new__(QueueSystem)
        queue._fail_item = AsyncMock()
        queue._release_cancelled_claim = AsyncMock()
        item = QueueItem(
            chat_id=1, message_id=2, filename="video.mp4",
            remote_dir="/backup/chat", status=FileStatus.PENDING_COMPRESS
        )

        async def fail():
            raise OSError("source file disappeared")

        result = await queue._run_claimed(item, "worker-1", fail)

        self.assertFalse(result)
        queue._fail_item.assert_awaited_once()
        recorded_error = queue._fail_item.await_args.args[1]
        self.assertIsInstance(recorded_error, OSError)
        self.assertEqual(str(recorded_error), "source file disappeared")
        queue._release_cancelled_claim.assert_not_awaited()

    async def test_unexpected_worker_failure_releases_claim_if_failure_cannot_be_persisted(self):
        queue = QueueSystem.__new__(QueueSystem)
        queue._fail_item = AsyncMock(side_effect=RuntimeError("database unavailable"))
        queue._release_cancelled_claim = AsyncMock()
        item = QueueItem(
            chat_id=1, message_id=2, filename="video.mp4",
            remote_dir="/backup/chat", status=FileStatus.PENDING_COMPRESS
        )

        async def fail():
            raise OSError("source file disappeared")

        result = await queue._run_claimed(item, "worker-1", fail)

        self.assertFalse(result)
        queue._fail_item.assert_awaited_once()
        recorded_error = queue._fail_item.await_args.args[1]
        self.assertIsInstance(recorded_error, OSError)
        self.assertEqual(str(recorded_error), "source file disappeared")
        queue._release_cancelled_claim.assert_awaited_once_with(item, "worker-1")

    async def test_cancelled_worker_releases_owned_claim_and_progress_atomically(self):
        connection = sqlite3.connect(":memory:")
        connection.row_factory = sqlite3.Row
        connection.executescript(
            """
            CREATE TABLE queue_processing (key TEXT PRIMARY KEY, worker_id TEXT);
            CREATE TABLE active_progress (key TEXT PRIMARY KEY);
            """
        )

        class DB:
            async def release_queue_claim(self, key, worker_id):
                row = connection.execute(
                    "SELECT worker_id FROM queue_processing WHERE key = ?", (key,)
                ).fetchone()
                if not row or row["worker_id"] != worker_id:
                    return False
                connection.execute("DELETE FROM active_progress WHERE key = ?", (key,))
                connection.execute(
                    "DELETE FROM queue_processing WHERE key = ? AND worker_id = ?",
                    (key, worker_id)
                )
                connection.commit()
                return True

        queue = QueueSystem.__new__(QueueSystem)
        queue.db = DB()
        queue.processor = type("Processor", (), {})()
        queue.processor.cleanup_partial = AsyncMock()
        item = QueueItem(
            chat_id=1, message_id=2, filename="video.mp4",
            remote_dir="/backup/chat", status=FileStatus.PENDING_DOWNLOAD
        )
        connection.execute(
            "INSERT INTO queue_processing VALUES (?, ?)", (item.key, "worker-1")
        )
        connection.execute("INSERT INTO active_progress VALUES (?)", (item.key,))
        connection.commit()

        async def cancelled():
            raise asyncio.CancelledError

        with self.assertRaises(asyncio.CancelledError):
            await queue._run_claimed(item, "worker-1", cancelled)

        self.assertEqual(
            connection.execute("SELECT COUNT(*) FROM queue_processing").fetchone()[0], 0
        )
        self.assertEqual(
            connection.execute("SELECT COUNT(*) FROM active_progress").fetchone()[0], 0
        )
        queue.processor.cleanup_partial.assert_not_awaited()
        connection.close()

    async def test_cancelled_worker_does_not_release_another_workers_claim(self):
        connection = sqlite3.connect(":memory:")
        connection.row_factory = sqlite3.Row
        connection.executescript(
            """
            CREATE TABLE queue_processing (key TEXT PRIMARY KEY, worker_id TEXT);
            CREATE TABLE active_progress (key TEXT PRIMARY KEY);
            """
        )

        class DB:
            async def release_queue_claim(self, key, worker_id):
                row = connection.execute(
                    "SELECT worker_id FROM queue_processing WHERE key = ?", (key,)
                ).fetchone()
                if not row or row["worker_id"] != worker_id:
                    return False
                connection.execute("DELETE FROM active_progress WHERE key = ?", (key,))
                connection.execute(
                    "DELETE FROM queue_processing WHERE key = ? AND worker_id = ?",
                    (key, worker_id)
                )
                connection.commit()
                return True

        queue = QueueSystem.__new__(QueueSystem)
        queue.db = DB()
        queue.processor = type("Processor", (), {})()
        item = QueueItem(
            chat_id=1, message_id=2, filename="video.mp4",
            remote_dir="/backup/chat", status=FileStatus.PENDING_CHECK
        )
        connection.execute(
            "INSERT INTO queue_processing VALUES (?, ?)", (item.key, "worker-2")
        )
        connection.execute("INSERT INTO active_progress VALUES (?)", (item.key,))
        connection.commit()
        await queue._release_cancelled_claim(item, "worker-1")
        self.assertEqual(
            connection.execute("SELECT worker_id FROM queue_processing WHERE key = ?", (item.key,)).fetchone()[0],
            "worker-2"
        )
        self.assertEqual(
            connection.execute("SELECT COUNT(*) FROM active_progress").fetchone()[0], 1
        )
        connection.close()



class QueueCleanupSafetyTests(unittest.IsolatedAsyncioTestCase):
    async def test_session_cleanup_preserves_user_files_and_failed_retry_artifacts(self):
        import os
        import tempfile
        import time
        from pathlib import Path

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            unrelated = root / "notes.txt"
            original = root / "photo.jpg"
            session = root / "user_session.session"
            orphan_compressed = root / "orphan.compressed.jpg"
            queued_compressed = root / "queued.compressed.jpg"
            failed_compressed = root / "failed.compressed.jpg"
            stale_part = root / "orphan.part"
            for path in (
                unrelated, original, session, orphan_compressed,
                queued_compressed, failed_compressed, stale_part
            ):
                path.write_bytes(b"keep")
            old_time = time.time() - 7200
            os.utime(stale_part, (old_time, old_time))

            class FakeDB:
                async def get_queue_items(self, status=None):
                    if status is not None:
                        return [{"local_path": "", "compressed_path": str(failed_compressed)}]
                    return [{"local_path": str(original), "compressed_path": str(queued_compressed)}]

            queue = QueueSystem.__new__(QueueSystem)
            queue.download_dir = directory
            queue.db = FakeDB()

            await queue.cleanup_all_downloads(force=True)

            self.assertTrue(unrelated.exists())
            self.assertTrue(original.exists())
            self.assertTrue(session.exists())
            self.assertFalse(orphan_compressed.exists())
            self.assertTrue(queued_compressed.exists())
            self.assertTrue(failed_compressed.exists())
            self.assertFalse(stale_part.exists())


class QueueScanNotificationTests(unittest.IsolatedAsyncioTestCase):
    async def test_incremental_scan_sends_summary_to_notifier(self):
        from unittest.mock import AsyncMock
        from queue_system import QueueSystem

        queue = QueueSystem.__new__(QueueSystem)
        queue._shutdown_manager = None
        queue.processor = type("Processor", (), {
            "_get_chat_name": AsyncMock(side_effect=["Chat A", "Chat B"])
        })()
        queue.db = type("FakeDB", (), {
            "update_scan_progress": AsyncMock()
        })()
        queue.tg = type("Telegram", (), {
            "incremental_scan_chat": AsyncMock(side_effect=[3, 2])
        })()
        queue.notifier = type("Notifier", (), {
            "send": AsyncMock()
        })()

        total = await queue._scan_new_files([1, 2])

        self.assertEqual(total, 5)
        queue.notifier.send.assert_awaited_once_with(
            "🔎 Автосканирование завершено\n"
            "Проверено чатов: 2\n"
            "Найдено новых файлов: 5"
        )

    async def test_incremental_scan_shutdown_clears_progress_without_completion_report(self):
        shutdown = type("Shutdown", (), {"is_requested": lambda self: True})()
        queue = QueueSystem.__new__(QueueSystem)
        queue._shutdown_manager = shutdown
        queue.processor = type("Processor", (), {
            "_get_chat_name": AsyncMock(return_value="Chat A")
        })()
        queue.db = type("FakeDB", (), {
            "update_scan_progress": AsyncMock(),
            "clear_scan_progress": AsyncMock(),
        })()
        queue.tg = type("Telegram", (), {
            "incremental_scan_chat": AsyncMock()
        })()
        queue.notifier = type("Notifier", (), {"send": AsyncMock()})()

        total = await queue._scan_new_files([1])

        self.assertEqual(total, 0)
        queue.db.clear_scan_progress.assert_awaited_once()
        queue.tg.incremental_scan_chat.assert_not_awaited()
        queue.notifier.send.assert_not_awaited()

    async def test_incremental_scan_failure_clears_stale_progress_and_propagates(self):
        queue = QueueSystem.__new__(QueueSystem)
        queue._shutdown_manager = None
        queue.processor = type("Processor", (), {
            "_get_chat_name": AsyncMock(return_value="Chat A")
        })()
        queue.db = type("FakeDB", (), {
            "update_scan_progress": AsyncMock(),
            "clear_scan_progress": AsyncMock(),
        })()
        queue.tg = type("Telegram", (), {
            "incremental_scan_chat": AsyncMock(
                side_effect=RuntimeError("Telegram history unavailable")
            )
        })()
        queue.notifier = type("Notifier", (), {"send": AsyncMock()})()

        with self.assertRaisesRegex(RuntimeError, "Telegram history unavailable"):
            await queue._scan_new_files([1])

        queue.db.clear_scan_progress.assert_awaited_once()
        queue.notifier.send.assert_not_awaited()



if __name__ == "__main__":
    unittest.main()
