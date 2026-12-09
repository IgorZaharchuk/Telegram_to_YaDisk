import asyncio
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

import aiosqlite
import database

from database import DatabaseManager


class FakeConnection:
    def __init__(self, fail_begin=False, fail_commit=False):
        self.fail_begin = fail_begin
        self.fail_commit = fail_commit
        self.calls = []

    async def execute(self, sql, params=()):
        self.calls.append(sql)
        if sql == "BEGIN IMMEDIATE" and self.fail_begin:
            raise sqlite3.OperationalError("cannot start a transaction within a transaction")
        return None

    async def commit(self):
        self.calls.append("COMMIT")
        if self.fail_commit:
            raise sqlite3.OperationalError("disk I/O error")

    async def rollback(self):
        self.calls.append("ROLLBACK")


class ScheduleTimeValidationTests(unittest.TestCase):
    def test_valid_single_digit_hour_is_supported(self):
        self.assertEqual(DatabaseManager._time_to_minutes("9:05"), 545)

    def test_out_of_range_or_malformed_time_is_rejected(self):
        for value in ("24:00", "12:60", "abc", "12", "1:2:3"):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    DatabaseManager._time_to_minutes(value)


class QueueLifecycleDatabaseTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.connection = await aiosqlite.connect(":memory:")
        self.connection.row_factory = aiosqlite.Row
        await self.connection.executescript("""
            CREATE TABLE queue_items (
                key TEXT PRIMARY KEY, chat_id INTEGER, message_id INTEGER,
                filename TEXT, file_type TEXT, status TEXT, attempts INTEGER,
                last_error TEXT, last_attempt_time REAL, compressed_path TEXT, updated_at REAL, created_at REAL
            );
            CREATE TABLE files (
                chat_id INTEGER, message_id INTEGER, state INTEGER,
                PRIMARY KEY (chat_id, message_id)
            );
            CREATE TABLE queue_processing (
                key TEXT PRIMARY KEY, worker_id TEXT, worker_type TEXT,
                started_at REAL, updated_at REAL
            );
            CREATE TABLE queue_retry (key TEXT PRIMARY KEY, retry_at REAL);
            CREATE TABLE active_progress (key TEXT PRIMARY KEY);
            INSERT INTO queue_items VALUES
                ('10:101', 10, 101, 'photo.jpg', 'photo', 'pending_check',
                 0, '', 0, '', 1, 1);
            INSERT INTO files VALUES (10, 101, 1);
        """)
        await self.connection.commit()
        self.manager = object.__new__(DatabaseManager)
        self.manager._write_lock = asyncio.Lock()
        self.manager.get_connection = AsyncMock(return_value=self.connection)

    async def asyncTearDown(self):
        await self.connection.close()

    async def test_claim_is_atomic_and_respects_existing_claim(self):
        self.assertEqual(
            await self.manager.claim_next_queue_item(
                'pending_check', 'worker-a', 'check'
            ),
            '10:101',
        )
        self.assertIsNone(
            await self.manager.claim_next_queue_item(
                'pending_check', 'worker-b', 'check'
            )
        )
        cursor = await self.connection.execute(
            "SELECT worker_id, worker_type FROM queue_processing WHERE key='10:101'"
        )
        row = await cursor.fetchone()
        self.assertEqual((row['worker_id'], row['worker_type']), ('worker-a', 'check'))

    async def test_release_and_update_require_current_worker_ownership(self):
        await self.manager.claim_next_queue_item(
            'pending_check', 'worker-a', 'check'
        )
        self.assertFalse(
            await self.manager.release_queue_claim('10:101', 'worker-b')
        )
        self.assertFalse(
            await self.manager.update_queue_item(
                '10:101', 'pending_download', 1, 'retry', True, 'worker-b'
            )
        )
        self.assertTrue(
            await self.manager.update_queue_item(
                '10:101', 'pending_download', 1, 'retry', True, 'worker-a'
            )
        )
        cursor = await self.connection.execute(
            "SELECT status, attempts, last_error FROM queue_items WHERE key='10:101'"
        )
        row = await cursor.fetchone()
        self.assertEqual(
            (row['status'], row['attempts'], row['last_error']),
            ('pending_download', 1, 'retry'),
        )
        cursor = await self.connection.execute(
            "SELECT COUNT(*) FROM queue_processing WHERE key='10:101'"
        )
        self.assertEqual((await cursor.fetchone())[0], 0)

    async def test_completion_checks_owner_before_deleting_queue_item(self):
        await self.manager.claim_next_queue_item(
            'pending_check', 'worker-a', 'check'
        )
        self.assertFalse(
            await self.manager.complete_queue_item('10:101', 'worker-b')
        )
        cursor = await self.connection.execute(
            "SELECT COUNT(*) FROM queue_items WHERE key='10:101'"
        )
        self.assertEqual((await cursor.fetchone())[0], 1)
        self.assertTrue(
            await self.manager.complete_queue_item('10:101', 'worker-a')
        )
        cursor = await self.connection.execute(
            "SELECT COUNT(*) FROM queue_items WHERE key='10:101'"
        )
        self.assertEqual((await cursor.fetchone())[0], 0)


    async def test_failure_requeues_retryable_error_and_preserves_compressed_path(self):
        await self.manager.claim_next_queue_item(
            'pending_check', 'worker-a', 'check'
        )
        outcome = await self.manager.fail_queue_item(
            key='10:101', chat_id=10, message_id=101, worker_id='worker-a',
            error='temporary network error', status=database.STATUS_PENDING_CHECK,
            attempts=1, last_attempt_time=100, retry_delay=5,
            compressed_path='/tmp/10:101.jpg',
        )
        self.assertEqual(outcome, 'retry')
        cursor = await self.connection.execute(
            "SELECT status, attempts, last_error, compressed_path FROM queue_items "
            "WHERE key='10:101'"
        )
        row = await cursor.fetchone()
        self.assertEqual(
            (row['status'], row['attempts'], row['last_error'], row['compressed_path']),
            ('pending_check', 1, 'temporary network error', '/tmp/10:101.jpg'),
        )
        cursor = await self.connection.execute(
            "SELECT retry_at FROM queue_retry WHERE key='10:101'"
        )
        self.assertIsNotNone(await cursor.fetchone())
        cursor = await self.connection.execute(
            "SELECT state FROM files WHERE chat_id=10 AND message_id=101"
        )
        self.assertEqual((await cursor.fetchone())['state'], database.STATE_SELECTED)

    async def test_final_failure_marks_file_error_and_does_not_schedule_retry(self):
        await self.manager.claim_next_queue_item(
            'pending_check', 'worker-a', 'check'
        )
        outcome = await self.manager.fail_queue_item(
            key='10:101', chat_id=10, message_id=101, worker_id='worker-a',
            error='Permission denied', status=database.STATUS_FAILED,
            attempts=3, last_attempt_time=100,
        )
        self.assertEqual(outcome, 'failed')
        cursor = await self.connection.execute(
            "SELECT state FROM files WHERE chat_id=10 AND message_id=101"
        )
        self.assertEqual((await cursor.fetchone())['state'], database.STATE_ERROR)
        cursor = await self.connection.execute("SELECT COUNT(*) FROM queue_retry")
        self.assertEqual((await cursor.fetchone())[0], 0)

    async def test_failure_does_not_touch_item_owned_by_another_worker(self):
        await self.manager.claim_next_queue_item(
            'pending_check', 'worker-a', 'check'
        )
        outcome = await self.manager.fail_queue_item(
            key='10:101', chat_id=10, message_id=101, worker_id='worker-b',
            error='temporary error', status=database.STATUS_PENDING_CHECK,
            attempts=1, last_attempt_time=100, retry_delay=5,
        )
        self.assertEqual(outcome, 'ignored')
        cursor = await self.connection.execute(
            "SELECT status, attempts FROM queue_items WHERE key='10:101'"
        )
        self.assertEqual(tuple(await cursor.fetchone()), ('pending_check', 0))

    async def test_failure_discards_item_if_file_was_deselected(self):
        await self.manager.claim_next_queue_item(
            'pending_check', 'worker-a', 'check'
        )
        await self.connection.execute(
            "UPDATE files SET state=? WHERE chat_id=10 AND message_id=101",
            (database.STATE_UNLOADED,),
        )
        await self.connection.commit()
        outcome = await self.manager.fail_queue_item(
            key='10:101', chat_id=10, message_id=101, worker_id='worker-a',
            error='temporary error', status=database.STATUS_PENDING_CHECK,
            attempts=1, last_attempt_time=100, retry_delay=5,
        )
        self.assertEqual(outcome, 'deselected')
        cursor = await self.connection.execute("SELECT COUNT(*) FROM queue_items")
        self.assertEqual((await cursor.fetchone())[0], 0)


class ScanSnapshotDatabaseTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.connection = await aiosqlite.connect(":memory:")
        self.connection.row_factory = aiosqlite.Row
        await self.connection.executescript("""
            CREATE TABLE topics (
                chat_id INTEGER, topic_id INTEGER, topic_name TEXT,
                PRIMARY KEY (chat_id, topic_id)
            );
            CREATE TABLE files (
                chat_id INTEGER, topic_id INTEGER, message_id INTEGER,
                state INTEGER, size INTEGER,
                PRIMARY KEY (chat_id, message_id)
            );
            CREATE TABLE queue_items (
                key TEXT PRIMARY KEY, chat_id INTEGER, topic_id INTEGER,
                message_id INTEGER
            );
            CREATE TABLE queue_retry (key TEXT PRIMARY KEY);
            CREATE TABLE active_progress (key TEXT PRIMARY KEY);
            CREATE TABLE queue_processing (key TEXT PRIMARY KEY);
            CREATE TABLE chat_stats (
                chat_id INTEGER PRIMARY KEY, total INTEGER, uploaded INTEGER,
                total_bytes INTEGER, uploaded_bytes INTEGER, updated_at REAL
            );
            INSERT INTO topics VALUES
                (10, 0, 'General'), (10, 1, 'Current'), (10, 7, 'Removed');
            INSERT INTO files VALUES
                (10, 0, 100, 5, 100),
                (10, 1, 101, 2, 200),
                (10, 7, 107, 5, 300),
                (10, 1, 999, 5, 400);
            INSERT INTO queue_items VALUES
                ('10:100', 10, 0, 100),
                ('10:107', 10, 7, 107),
                ('10:999', 10, 1, 999);
            INSERT INTO queue_retry VALUES ('10:107'), ('10:999');
            INSERT INTO active_progress VALUES ('10:107'), ('10:999');
            INSERT INTO queue_processing VALUES ('10:107'), ('10:999');
            INSERT INTO chat_stats VALUES (10, 4, 0, 1000, 0, 1);
        """)
        await self.connection.commit()
        self.manager = object.__new__(DatabaseManager)
        self.manager._write_lock = asyncio.Lock()
        self.manager.get_connection = AsyncMock(return_value=self.connection)

    async def asyncTearDown(self):
        await self.connection.close()

    async def test_complete_scan_removes_stale_topics_files_and_queue_records(self):
        removed = await self.manager.reconcile_full_scan_snapshot(
            10, {100, 101}, {0, 1}, True
        )
        self.assertEqual(removed, [(7, 'Removed')])
        cursor = await self.connection.execute(
            "SELECT topic_id FROM topics WHERE chat_id=10 ORDER BY topic_id"
        )
        self.assertEqual([row[0] for row in await cursor.fetchall()], [0, 1])
        cursor = await self.connection.execute(
            "SELECT message_id FROM files WHERE chat_id=10 ORDER BY message_id"
        )
        self.assertEqual([row[0] for row in await cursor.fetchall()], [100, 101])
        cursor = await self.connection.execute(
            "SELECT key FROM queue_items ORDER BY key"
        )
        self.assertEqual([row[0] for row in await cursor.fetchall()], ['10:100'])
        for table in ('queue_retry', 'active_progress', 'queue_processing'):
            cursor = await self.connection.execute(f"SELECT COUNT(*) FROM {table}")
            self.assertEqual((await cursor.fetchone())[0], 0)

    async def test_incomplete_topic_list_preserves_topics_but_removes_stale_messages(self):
        removed = await self.manager.reconcile_full_scan_snapshot(
            10, {100, 101}, {0, 1}, False
        )
        self.assertEqual(removed, [])
        cursor = await self.connection.execute(
            "SELECT topic_id FROM topics WHERE chat_id=10 ORDER BY topic_id"
        )
        self.assertEqual([row[0] for row in await cursor.fetchall()], [0, 1, 7])
        cursor = await self.connection.execute(
            "SELECT message_id FROM files WHERE chat_id=10 ORDER BY message_id"
        )
        self.assertEqual([row[0] for row in await cursor.fetchall()], [100, 101])

    async def test_chat_file_stats_are_recalculated_from_persisted_files(self):
        await self.manager.recalculate_chat_file_stats(10)
        cursor = await self.connection.execute(
            "SELECT total, uploaded, total_bytes, uploaded_bytes "
            "FROM chat_stats WHERE chat_id=10"
        )
        self.assertEqual(tuple(await cursor.fetchone()), (4, 1, 1000, 200))


class QueueRecoveryDatabaseTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.connection = await aiosqlite.connect(":memory:")
        self.connection.row_factory = aiosqlite.Row
        await self.connection.executescript("""
            CREATE TABLE queue_items (
                key TEXT PRIMARY KEY, chat_id INTEGER, message_id INTEGER,
                filename TEXT, status TEXT, attempts INTEGER, max_attempts INTEGER,
                last_error TEXT, updated_at REAL
            );
            CREATE TABLE queue_processing (key TEXT PRIMARY KEY, updated_at REAL);
            CREATE TABLE queue_retry (key TEXT PRIMARY KEY);
            CREATE TABLE active_progress (key TEXT PRIMARY KEY);
            CREATE TABLE files (chat_id INTEGER, topic_id INTEGER, message_id INTEGER, state INTEGER);
            CREATE TABLE topics (
                chat_id INTEGER, topic_id INTEGER, topic_name TEXT, is_selected INTEGER
            );
            INSERT INTO queue_items VALUES
                ('10:101', 10, 101, 'recover.jpg', 'pending_upload', 1, 3, '', 1),
                ('10:102', 10, 102, 'failed.jpg', 'pending_download', 3, 3, '', 1),
                ('10:103', 10, 103, 'deselected.jpg', 'pending_compress', 0, 3, '', 1);
            INSERT INTO queue_processing VALUES
                ('10:101', 1), ('10:102', 1), ('10:103', 1), ('10:999', 1);
            INSERT INTO queue_retry VALUES ('10:101'), ('10:102'), ('10:103');
            INSERT INTO active_progress VALUES ('10:101'), ('10:102'), ('10:103'), ('10:999');
            INSERT INTO files VALUES
                (10, 1, 101, 1), (10, 1, 102, 1), (10, 2, 103, 5);
            INSERT INTO topics VALUES
                (10, 1, 'Selected topic', 1), (10, 2, 'Other topic', 0);
        """)
        await self.connection.commit()
        self.manager = object.__new__(DatabaseManager)
        self.manager._write_lock = asyncio.Lock()
        self.manager.get_connection = AsyncMock(return_value=self.connection)

    async def asyncTearDown(self):
        await self.connection.close()

    async def test_recovery_rolls_back_inflight_items_regardless_of_retry_count(self):
        result = await self.manager.recover_stuck_queue_items(10)
        self.assertEqual(result['stuck_count'], 2)
        self.assertEqual(result['orphan_processing'], 1)
        self.assertEqual(result['orphan_progress'], 1)
        self.assertEqual(
            result['recovered'],
            [
                ('recover.jpg', 'pending_upload', 'pending_compress'),
                ('failed.jpg', 'pending_download', 'pending_check'),
            ],
        )
        cursor = await self.connection.execute(
            "SELECT key, status FROM queue_items ORDER BY key"
        )
        self.assertEqual(
            [(row['key'], row['status']) for row in await cursor.fetchall()],
            [('10:101', 'pending_compress'), ('10:102', 'pending_check')],
        )
        cursor = await self.connection.execute(
            "SELECT state FROM files WHERE chat_id=10 AND message_id=102"
        )
        self.assertEqual((await cursor.fetchone())[0], database.STATE_SELECTED)

    async def test_new_files_are_selected_only_inside_selected_topics(self):
        await self.connection.executescript("""
            INSERT INTO files VALUES (10, 3, 201, 0), (10, 4, 202, 0);
            INSERT INTO topics VALUES (10, 3, 'New selected', 1), (10, 4, 'New unselected', 0);
        """)
        await self.connection.commit()
        updated = await self.manager.select_new_files_in_selected_topics([10])
        self.assertEqual(updated, [(10, 'New selected', 1)])
        cursor = await self.connection.execute(
            "SELECT message_id, state FROM files WHERE message_id IN (201, 202) ORDER BY message_id"
        )
        self.assertEqual(
            [(row['message_id'], row['state']) for row in await cursor.fetchall()],
            [(201, database.STATE_SELECTED), (202, database.STATE_NEW)],
        )


class FileErrorResetQueueConsistencyTests(unittest.IsolatedAsyncioTestCase):
    async def test_chat_and_topic_error_reset_remove_terminal_queue_rows(self):
        connection = await aiosqlite.connect(":memory:")
        connection.row_factory = aiosqlite.Row
        await connection.executescript("""
            CREATE TABLE files (
                chat_id INTEGER, topic_id INTEGER, message_id INTEGER,
                state INTEGER, attempts INTEGER, last_error TEXT
            );
            CREATE TABLE queue_items (
                key TEXT PRIMARY KEY, chat_id INTEGER, topic_id INTEGER,
                status TEXT
            );
            CREATE TABLE queue_retry (key TEXT PRIMARY KEY);
            CREATE TABLE queue_processing (key TEXT PRIMARY KEY);
            CREATE TABLE active_progress (key TEXT PRIMARY KEY);
            CREATE TABLE chat_stats (chat_id INTEGER PRIMARY KEY, errors INTEGER);
            INSERT INTO files VALUES
                (10, 1, 101, 4, 3, 'topic error'),
                (10, 1, 102, 4, 4, 'topic error 2'),
                (10, 2, 201, 4, 5, 'chat error'),
                (20, 1, 301, 4, 2, 'other chat error');
            INSERT INTO queue_items VALUES
                ('10:101', 10, 1, 'failed'),
                ('10:102', 10, 1, 'failed'),
                ('10:201', 10, 2, 'failed'),
                ('20:301', 20, 1, 'failed'),
                ('10:999', 10, 9, 'pending_check');
            INSERT INTO queue_retry VALUES
                ('10:101'), ('10:102'), ('10:201'), ('20:301');
            INSERT INTO active_progress VALUES
                ('10:101'), ('10:102'), ('10:201'), ('20:301');
            INSERT INTO queue_processing VALUES
                ('10:101'), ('10:102'), ('10:201'), ('20:301');
            INSERT INTO chat_stats VALUES (10, 3), (20, 1);
        """)
        await connection.commit()
        manager = object.__new__(DatabaseManager)
        manager._write_lock = asyncio.Lock()
        manager.get_connection = AsyncMock(return_value=connection)
        try:
            self.assertEqual(await manager.reset_topic_errors(10, 1), 2)
            cursor = await connection.execute(
                "SELECT message_id, state, attempts, last_error FROM files "
                "WHERE chat_id=10 ORDER BY message_id"
            )
            self.assertEqual(
                [(r["message_id"], r["state"], r["attempts"], r["last_error"])
                 for r in await cursor.fetchall()],
                [
                    (101, database.STATE_UNLOADED, 0, None),
                    (102, database.STATE_UNLOADED, 0, None),
                    (201, database.STATE_ERROR, 5, "chat error"),
                ],
            )
            cursor = await connection.execute("SELECT key FROM queue_items ORDER BY key")
            self.assertEqual(
                [r["key"] for r in await cursor.fetchall()],
                ["10:201", "10:999", "20:301"],
            )
            cursor = await connection.execute("SELECT key FROM queue_retry ORDER BY key")
            self.assertEqual([r["key"] for r in await cursor.fetchall()],
                             ["10:201", "20:301"])
            cursor = await connection.execute("SELECT key FROM active_progress ORDER BY key")
            self.assertEqual([r["key"] for r in await cursor.fetchall()],
                             ["10:201", "20:301"])
            cursor = await connection.execute("SELECT key FROM queue_processing ORDER BY key")
            self.assertEqual([r["key"] for r in await cursor.fetchall()],
                             ["10:201", "20:301"])
            cursor = await connection.execute("SELECT errors FROM chat_stats WHERE chat_id=10")
            self.assertEqual((await cursor.fetchone())["errors"], 1)

            self.assertEqual(await manager.reset_chat_errors(10), 1)
            cursor = await connection.execute(
                "SELECT message_id, state FROM files WHERE chat_id=10 ORDER BY message_id"
            )
            self.assertEqual(
                [(r["message_id"], r["state"]) for r in await cursor.fetchall()],
                [
                    (101, database.STATE_UNLOADED),
                    (102, database.STATE_UNLOADED),
                    (201, database.STATE_UNLOADED),
                ],
            )
            cursor = await connection.execute("SELECT key FROM queue_items ORDER BY key")
            self.assertEqual([r["key"] for r in await cursor.fetchall()],
                             ["10:999", "20:301"])
            cursor = await connection.execute("SELECT key FROM queue_processing ORDER BY key")
            self.assertEqual([r["key"] for r in await cursor.fetchall()],
                             ["20:301"])
            cursor = await connection.execute("SELECT errors FROM chat_stats WHERE chat_id=10")
            self.assertEqual((await cursor.fetchone())["errors"], 0)
        finally:
            await connection.close()


class MainProcessStatusTests(unittest.TestCase):
    def test_status_uses_configured_json_pid_record(self):
        with patch.dict("os.environ", {"TG2YA_PID_FILE": "/tmp/tg2ya-test.pid"}):
            with patch(
                "process_control.get_owned_main_pid", return_value=12345
            ) as get_owned:
                self.assertTrue(database._is_main_process_alive())
        args = get_owned.call_args.args
        self.assertEqual(args[0], "/tmp/tg2ya-test.pid")
        self.assertEqual(Path(args[1]).name, "main.py")

    def test_status_reports_missing_or_unowned_process(self):
        with patch(
            "process_control.get_owned_main_pid", return_value=None
        ):
            self.assertFalse(database._is_main_process_alive())


class FileSelectionSemanticsTests(unittest.IsolatedAsyncioTestCase):
    async def test_unuploaded_excludes_uploaded_but_all_includes_every_file(self):
        connection = await aiosqlite.connect(":memory:")
        connection.row_factory = aiosqlite.Row
        await connection.executescript("""
            CREATE TABLE files (
                chat_id INTEGER, topic_id INTEGER, message_id INTEGER,
                state INTEGER, md5 TEXT, force_overwrite INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(chat_id, message_id)
            );
            CREATE TABLE queue_items (
                key TEXT PRIMARY KEY, status TEXT, attempts INTEGER,
                last_error TEXT, last_attempt_time REAL, updated_at REAL,
                local_path TEXT, compressed_path TEXT
            );
            CREATE TABLE queue_retry (key TEXT PRIMARY KEY);
            CREATE TABLE queue_processing (key TEXT PRIMARY KEY);
            CREATE TABLE active_progress (key TEXT PRIMARY KEY);
            CREATE TABLE chat_stats (chat_id INTEGER PRIMARY KEY, errors INTEGER);
            INSERT INTO files (chat_id, topic_id, message_id, state, md5) VALUES
                (123, 7, 10, 5, NULL),
                (123, 7, 20, 0, NULL),
                (123, 7, 30, 4, NULL),
                (123, 7, 40, 2, 'uploaded-md5'),
                (123, 7, 50, 3, 'skipped-md5');
            INSERT INTO queue_items VALUES
                ('123:10', 'pending_download', 0, NULL, 1, 1, '/active-10', ''),
                ('123:20', 'pending_upload', 0, NULL, 1, 1, '/active-20', ''),
                ('123:30', 'failed', 2, 'error', 1, 1, '/error', ''),
                ('123:40', 'completed', 1, NULL, 2, 2, '/uploaded', '/compressed'),
                ('123:50', 'completed', 1, NULL, 3, 3, '/skipped', '/compressed');
            INSERT INTO queue_retry VALUES ('123:30'), ('123:40'), ('123:50');
            INSERT INTO queue_processing VALUES ('123:10'), ('123:20'), ('123:30'), ('123:40'), ('123:50');
            INSERT INTO active_progress VALUES ('123:10'), ('123:20'), ('123:30'), ('123:40'), ('123:50');
            INSERT INTO chat_stats VALUES (123, 1);
        """)
        await connection.commit()
        manager = object.__new__(DatabaseManager)
        manager._write_lock = asyncio.Lock()
        manager.get_connection = AsyncMock(return_value=connection)
        try:
            count = await manager.select_unuploaded_files(123, 7)
            self.assertEqual(count, 3)
            for table in ("queue_processing", "active_progress"):
                cursor = await connection.execute(f"SELECT key FROM {table} ORDER BY key")
                self.assertEqual(
                    [row["key"] for row in await cursor.fetchall()],
                    ["123:10", "123:20", "123:40", "123:50"]
                )
            cursor = await connection.execute(
                "SELECT message_id, state, md5, force_overwrite FROM files ORDER BY message_id"
            )
            rows = await cursor.fetchall()
            self.assertEqual(
                [(row["message_id"], row["state"], row["md5"], row["force_overwrite"]) for row in rows],
                [
                    (10, database.STATE_SELECTED, None, 0),
                    (20, database.STATE_SELECTED, None, 0),
                    (30, database.STATE_SELECTED, None, 0),
                    (40, database.STATE_UPLOADED, "uploaded-md5", 0),
                    (50, database.STATE_SKIPPED, "skipped-md5", 0),
                ],
            )
            count = await manager.select_all_files(123, 7)
            self.assertEqual(count, 2)
            for table in ("queue_processing", "active_progress"):
                cursor = await connection.execute(f"SELECT key FROM {table} ORDER BY key")
                self.assertEqual(
                    [row["key"] for row in await cursor.fetchall()], ["123:10", "123:20"]
                )
            cursor = await connection.execute(
                "SELECT message_id, state, md5, force_overwrite FROM files ORDER BY message_id"
            )
            rows = await cursor.fetchall()
            self.assertEqual(
                [(row["message_id"], row["state"], row["md5"], row["force_overwrite"]) for row in rows],
                [
                    (10, database.STATE_SELECTED, None, 0),
                    (20, database.STATE_SELECTED, None, 0),
                    (30, database.STATE_SELECTED, None, 0),
                    (40, database.STATE_SELECTED, None, 1),
                    (50, database.STATE_SELECTED, None, 1),
                ],
            )
        finally:
            await connection.close()


class BulkTopicSelectionTests(unittest.IsolatedAsyncioTestCase):
    async def test_select_single_topic_preserves_active_worker_claim(self):
        connection = await aiosqlite.connect(":memory:")
        connection.row_factory = aiosqlite.Row
        await connection.executescript("""
            CREATE TABLE topics (chat_id INTEGER, topic_id INTEGER, is_selected INTEGER);
            CREATE TABLE files (
                chat_id INTEGER, topic_id INTEGER, message_id INTEGER,
                state INTEGER, md5 TEXT, force_overwrite INTEGER
            );
            CREATE TABLE queue_items (
                key TEXT PRIMARY KEY, chat_id INTEGER, topic_id INTEGER,
                message_id INTEGER, status TEXT, attempts INTEGER,
                last_error TEXT, last_attempt_time REAL, updated_at REAL,
                local_path TEXT, compressed_path TEXT
            );
            CREATE TABLE queue_retry (key TEXT PRIMARY KEY);
            CREATE TABLE queue_processing (key TEXT PRIMARY KEY);
            CREATE TABLE active_progress (key TEXT PRIMARY KEY);
            INSERT INTO topics VALUES (10, 1, 0);
            INSERT INTO files VALUES
                (10, 1, 101, 2, 'uploaded-md5', 0),
                (10, 1, 102, 1, NULL, 0),
                (10, 1, 103, 4, NULL, 0);
            INSERT INTO queue_items VALUES
                ('10:101', 10, 1, 101, 'completed', 1, NULL, 1, 1, '/old', ''),
                ('10:102', 10, 1, 102, 'pending_upload', 0, NULL, 1, 1, '/active', ''),
                ('10:103', 10, 1, 103, 'failed', 3, 'error', 1, 1, '', '');
            INSERT INTO queue_retry VALUES ('10:101'), ('10:102'), ('10:103');
            INSERT INTO queue_processing VALUES ('10:101'), ('10:102'), ('10:103');
            INSERT INTO active_progress VALUES ('10:101'), ('10:102'), ('10:103');
        """)
        await connection.commit()
        manager = object.__new__(DatabaseManager)
        manager._write_lock = asyncio.Lock()
        manager.get_connection = AsyncMock(return_value=connection)
        try:
            await manager.select_topic(10, 1)
            for table in ("queue_processing", "active_progress"):
                cursor = await connection.execute(
                    f"SELECT key FROM {table} ORDER BY key"
                )
                self.assertEqual(
                    [row["key"] for row in await cursor.fetchall()], ["10:102"]
                )
            cursor = await connection.execute(
                "SELECT status FROM queue_items WHERE key='10:102'"
            )
            self.assertEqual((await cursor.fetchone())["status"], "pending_upload")
            cursor = await connection.execute(
                "SELECT status FROM queue_items WHERE key='10:101'"
            )
            self.assertEqual((await cursor.fetchone())["status"], database.STATUS_PENDING_CHECK)
        finally:
            await connection.close()

    async def test_select_and_deselect_all_topics_are_atomic_and_reset_terminal_files(self):
        connection = await aiosqlite.connect(":memory:")
        connection.row_factory = aiosqlite.Row
        await connection.executescript("""
            CREATE TABLE topics (
                chat_id INTEGER, topic_id INTEGER, is_selected INTEGER,
                PRIMARY KEY (chat_id, topic_id)
            );
            CREATE TABLE files (
                chat_id INTEGER, topic_id INTEGER, message_id INTEGER,
                state INTEGER, md5 TEXT, force_overwrite INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (chat_id, message_id)
            );
            CREATE TABLE queue_items (
                key TEXT PRIMARY KEY, chat_id INTEGER, topic_id INTEGER,
                message_id INTEGER, status TEXT, attempts INTEGER, last_error TEXT,
                last_attempt_time REAL, updated_at REAL,
                local_path TEXT, compressed_path TEXT
            );
            CREATE TABLE queue_retry (key TEXT PRIMARY KEY);
            CREATE TABLE queue_processing (key TEXT PRIMARY KEY);
            CREATE TABLE active_progress (key TEXT PRIMARY KEY);
            INSERT INTO topics VALUES (10, 1, 0), (10, 2, 0);
            INSERT INTO files VALUES
                (10, 1, 101, 2, 'uploaded-md5', 0),
                (10, 1, 102, 3, 'skipped-md5', 0),
                (10, 2, 201, 5, NULL, 0),
                (10, 2, 202, 4, NULL, 0),
                (10, 1, 203, 1, NULL, 0),
                (20, 1, 301, 2, 'other-chat', 0);
            INSERT INTO queue_items VALUES
                ('10:101', 10, 1, 101, 'completed', 2, NULL, 1, 1, '/old/101', '/old/101-c'),
                ('10:102', 10, 1, 102, 'completed', 2, NULL, 1, 1, '/old/102', '/old/102-c'),
                ('10:201', 10, 2, 201, 'failed', 3, 'error', 2, 2, '', ''),
                ('10:202', 10, 2, 202, 'failed', 3, 'terminal error', 3, 3, '', ''),
                ('10:203', 10, 1, 203, 'pending_upload', 0, NULL, 1, 1, '/active/203', ''),
                ('20:301', 20, 1, 301, 'completed', 1, NULL, 1, 1, '/other', '');
            INSERT INTO queue_retry VALUES ('10:101'), ('10:102'), ('10:201');
            INSERT INTO queue_processing VALUES ('10:101'), ('10:102'), ('10:201'), ('10:203');
            INSERT INTO active_progress VALUES ('10:101'), ('10:102'), ('10:201'), ('10:203');
        """)
        await connection.commit()
        manager = object.__new__(DatabaseManager)
        manager._write_lock = asyncio.Lock()
        manager.get_connection = AsyncMock(return_value=connection)
        try:
            await manager.set_all_topics_selected(10, selected=True)
            cursor = await connection.execute(
                "SELECT topic_id, is_selected FROM topics WHERE chat_id=10 ORDER BY topic_id"
            )
            self.assertEqual([(r["topic_id"], r["is_selected"]) for r in await cursor.fetchall()],
                             [(1, 1), (2, 1)])
            cursor = await connection.execute(
                "SELECT message_id, state, md5, force_overwrite FROM files WHERE chat_id=10 ORDER BY message_id"
            )
            self.assertEqual(
                [(r["message_id"], r["state"], r["md5"], r["force_overwrite"]) for r in await cursor.fetchall()],
                [
                    (101, database.STATE_SELECTED, None, 1),
                    (102, database.STATE_SELECTED, None, 1),
                    (201, database.STATE_SELECTED, None, 0),
                    (202, database.STATE_ERROR, None, 0),
                    (203, database.STATE_SELECTED, None, 0),
                ],
            )
            cursor = await connection.execute(
                "SELECT key, status, attempts, local_path, compressed_path FROM queue_items WHERE chat_id=10 ORDER BY key"
            )
            rows = await cursor.fetchall()
            self.assertEqual(
                [(r["key"], r["status"], r["attempts"], r["local_path"], r["compressed_path"]) for r in rows],
                [
                    ("10:101", "pending_check", 0, "", ""),
                    ("10:102", "pending_check", 0, "", ""),
                    ("10:201", "pending_check", 0, "", ""),
                    ("10:202", "failed", 3, "", ""),
                    ("10:203", "pending_upload", 0, "/active/203", ""),
                ],
            )
            cursor = await connection.execute("SELECT COUNT(*) FROM queue_retry WHERE key LIKE '10:%'")
            self.assertEqual((await cursor.fetchone())[0], 0)
            for table in ("queue_processing", "active_progress"):
                cursor = await connection.execute(
                    f"SELECT key FROM {table} ORDER BY key"
                )
                self.assertEqual(
                    [row["key"] for row in await cursor.fetchall()], ["10:203"]
                )

            await manager.set_all_topics_selected(10, selected=False)
            cursor = await connection.execute(
                "SELECT topic_id, is_selected FROM topics WHERE chat_id=10 ORDER BY topic_id"
            )
            self.assertEqual([(r["topic_id"], r["is_selected"]) for r in await cursor.fetchall()],
                             [(1, 0), (2, 0)])
            cursor = await connection.execute(
                "SELECT message_id, state, force_overwrite FROM files WHERE chat_id=10 ORDER BY message_id"
            )
            self.assertEqual(
                [(r["message_id"], r["state"], r["force_overwrite"]) for r in await cursor.fetchall()],
                [
                    (101, database.STATE_UNLOADED, 0),
                    (102, database.STATE_UNLOADED, 0),
                    (201, database.STATE_UNLOADED, 0),
                    (202, database.STATE_ERROR, 0),
                    (203, database.STATE_UNLOADED, 0),
                ],
            )
            cursor = await connection.execute(
                "SELECT state FROM files WHERE chat_id=20 AND message_id=301"
            )
            self.assertEqual((await cursor.fetchone())["state"], database.STATE_UPLOADED)
            for table in ("queue_processing", "active_progress"):
                cursor = await connection.execute(
                    f"SELECT key FROM {table} ORDER BY key"
                )
                self.assertEqual([row["key"] for row in await cursor.fetchall()], ["10:203"])
        finally:
            await connection.close()

    async def test_select_new_files_uses_single_bulk_transaction(self):
        connection = await aiosqlite.connect(":memory:")
        connection.row_factory = aiosqlite.Row
        await connection.executescript("""
            CREATE TABLE files (
                chat_id INTEGER, topic_id INTEGER, message_id INTEGER,
                state INTEGER, md5 TEXT, force_overwrite INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(chat_id, message_id)
            );
            CREATE TABLE queue_items (
                key TEXT PRIMARY KEY, status TEXT, attempts INTEGER,
                last_error TEXT, last_attempt_time REAL, updated_at REAL,
                local_path TEXT, compressed_path TEXT
            );
            CREATE TABLE queue_retry (key TEXT PRIMARY KEY);
            CREATE TABLE chat_stats (chat_id INTEGER PRIMARY KEY, errors INTEGER);
            INSERT INTO files VALUES (10, 1, 101, 0, NULL, 0), (10, 1, 102, 1, NULL, 0), (10, 1, 103, 2, 'done', 0);
        """)
        await connection.commit()
        manager = object.__new__(DatabaseManager)
        manager._write_lock = asyncio.Lock()
        manager.get_connection = AsyncMock(return_value=connection)
        try:
            self.assertEqual(await manager.select_new_files(10, 1), 1)
            cursor = await connection.execute("SELECT message_id, state FROM files ORDER BY message_id")
            self.assertEqual([(r["message_id"], r["state"]) for r in await cursor.fetchall()],
                             [(101, database.STATE_SELECTED), (102, database.STATE_SELECTED), (103, database.STATE_UPLOADED)])
        finally:
            await connection.close()


class DatabaseMigrationTests(unittest.IsolatedAsyncioTestCase):
    async def test_v4_database_migrates_remote_overwrite_columns(self):
        connection = await aiosqlite.connect(":memory:")
        try:
            connection.row_factory = aiosqlite.Row
            await connection.execute(
                "CREATE TABLE app_state (key TEXT PRIMARY KEY, value TEXT, updated_at REAL)"
            )
            await connection.execute(
                """CREATE TABLE files (
                    chat_id INTEGER, topic_id INTEGER, message_id INTEGER,
                    filename TEXT, file_type TEXT, size INTEGER, state INTEGER,
                    attempts INTEGER, last_error TEXT, file_id TEXT, dc_id INTEGER,
                    timestamp REAL, md5 TEXT, PRIMARY KEY(chat_id, message_id)
                )"""
            )
            await connection.execute(
                "INSERT INTO app_state (key, value, updated_at) VALUES ('schema_version', '4', 0)"
            )
            await connection.commit()

            manager = object.__new__(DatabaseManager)
            manager._db = connection
            await manager._migrate_schema()

            cursor = await connection.execute("PRAGMA table_info(files)")
            columns = {row["name"] for row in await cursor.fetchall()}
            version = await connection.execute(
                "SELECT value FROM app_state WHERE key='schema_version'"
            )
            version_row = await version.fetchone()

            self.assertIn("remote_filename", columns)
            self.assertIn("remote_dir", columns)
            self.assertIn("force_overwrite", columns)
            self.assertEqual(json.loads(version_row["value"]), database.SCHEMA_VERSION)
        finally:
            await connection.close()


class DatabaseTransactionTests(unittest.IsolatedAsyncioTestCase):
    def make_manager(self, connection):
        manager = object.__new__(DatabaseManager)
        manager._write_lock = asyncio.Lock()
        manager.get_connection = AsyncMock(return_value=connection)
        return manager

    async def test_deselection_guard_is_atomic_and_respects_worker_ownership(self):
        connection = await aiosqlite.connect(":memory:")
        connection.row_factory = aiosqlite.Row
        await connection.executescript("""
            CREATE TABLE files (chat_id INTEGER, message_id INTEGER, state INTEGER);
            CREATE TABLE queue_items (key TEXT PRIMARY KEY);
            CREATE TABLE queue_processing (key TEXT PRIMARY KEY, worker_id TEXT);
            CREATE TABLE queue_retry (key TEXT PRIMARY KEY);
            CREATE TABLE active_progress (key TEXT PRIMARY KEY);
            INSERT INTO files VALUES (10, 101, 1);
            INSERT INTO files VALUES (10, 102, 5);
            INSERT INTO queue_items VALUES ('10:101');
            INSERT INTO queue_items VALUES ('10:102');
            INSERT INTO queue_processing VALUES ('10:101', 'worker-a');
            INSERT INTO queue_processing VALUES ('10:102', 'worker-b');
            INSERT INTO queue_retry VALUES ('10:101');
            INSERT INTO active_progress VALUES ('10:101');
        """)
        manager = self.make_manager(connection)

        try:
            # A selected file remains queued, even if this worker calls the guard.
            self.assertFalse(await manager.discard_queue_item_if_unselected(
                10, 101, "10:101", "worker-a"
            ))
            self.assertTrue(await manager.discard_queue_item_if_unselected(
                10, 101, "10:101", "worker-b"
            ))
            cursor = await connection.execute(
                "SELECT COUNT(*) FROM queue_items WHERE key='10:101'"
            )
            self.assertEqual((await cursor.fetchone())[0], 1)
            # A deselected file is not deleted by a worker that lost ownership.
            self.assertTrue(await manager.discard_queue_item_if_unselected(
                10, 102, "10:102", "worker-a"
            ))
            cursor = await connection.execute(
                "SELECT COUNT(*) FROM queue_items WHERE key='10:102'"
            )
            self.assertEqual((await cursor.fetchone())[0], 1)

            # The current owner atomically removes the deselected task and auxiliaries.
            self.assertTrue(await manager.discard_queue_item_if_unselected(
                10, 102, "10:102", "worker-b"
            ))
            for table in ("queue_items", "queue_processing"):
                cursor = await connection.execute(
                    f"SELECT COUNT(*) FROM {table} WHERE key='10:102'"
                )
                self.assertEqual((await cursor.fetchone())[0], 0)
            for table in ("queue_retry", "active_progress"):
                cursor = await connection.execute(
                    f"SELECT COUNT(*) FROM {table} WHERE key='10:101'"
                )
                self.assertEqual((await cursor.fetchone())[0], 1)
        finally:
            await connection.close()

    async def test_begin_failure_is_not_silently_ignored(self):
        connection = FakeConnection(fail_begin=True)
        manager = self.make_manager(connection)
        operation = AsyncMock()

        with self.assertRaisesRegex(sqlite3.OperationalError, "within a transaction"):
            await manager._with_transaction(operation)

        operation.assert_not_awaited()
        self.assertNotIn("COMMIT", connection.calls)

    async def test_delete_chat_decrements_its_file_error_stage_counters(self):
        connection = await aiosqlite.connect(":memory:")
        connection.row_factory = aiosqlite.Row
        await connection.executescript("""
            CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT, updated_at REAL);
            CREATE TABLE app_state (key TEXT PRIMARY KEY, value TEXT, updated_at REAL);
            CREATE TABLE chat_stats (
                chat_id INTEGER PRIMARY KEY, uploaded INTEGER, compressed INTEGER,
                saved_bytes INTEGER, total_bytes INTEGER
            );
            CREATE TABLE history (
                timestamp REAL, chat_id INTEGER, status TEXT, details TEXT,
                size INTEGER, compressed_size INTEGER, stage TEXT
            );
            CREATE TABLE file_errors (
                timestamp REAL, chat_id INTEGER, chat_name TEXT, topic_id INTEGER,
                topic_name TEXT, message_id INTEGER, filename TEXT, stage TEXT, error TEXT
            );
            CREATE TABLE stage_stats (
                stage TEXT PRIMARY KEY, processed INTEGER DEFAULT 0,
                skipped INTEGER DEFAULT 0, from_cache INTEGER DEFAULT 0,
                success INTEGER DEFAULT 0, failed INTEGER DEFAULT 0,
                saved_bytes INTEGER DEFAULT 0, updated_at REAL
            );
            CREATE TABLE queue_processing (key TEXT PRIMARY KEY);
            CREATE TABLE queue_retry (key TEXT PRIMARY KEY);
            CREATE TABLE active_progress (key TEXT PRIMARY KEY);
            CREATE TABLE queue_items (key TEXT PRIMARY KEY, chat_id INTEGER);
            CREATE TABLE files (chat_id INTEGER);
            CREATE TABLE topics (chat_id INTEGER);
            CREATE TABLE chat_names (chat_id INTEGER);
            CREATE TABLE scan_progress (chat_id INTEGER);
            INSERT INTO settings VALUES ('chat_ids', '[10, 20]', 1);
            INSERT INTO chat_stats VALUES (10, 0, 0, 0, 0);
            INSERT INTO chat_names VALUES (20);
            -- Error details may already have been cleared; history remains the
            -- source for reconciling lifetime stage counters.
            INSERT INTO file_errors VALUES
                (4, 20, 'B', 1, 'T', 4, 'd', 'download', 'e4');
            INSERT INTO history VALUES
                (1, 10, 'error', '{}', 0, 0, 'download'),
                (2, 10, 'error', '{}', 0, 0, 'download'),
                (3, 10, 'error', '{}', 0, 0, 'compress'),
                (4, 20, 'error', '{}', 0, 0, 'download'),
                (5, 10, 'uploaded', '{}', 100, 0, 'upload'),
                (6, 10, 'uploaded', '{}', 100, 0, 'upload'),
                (7, 10, 'compressed', '{}', 1000, 900, 'compress'),
                (8, 10, 'compressed', '{}', 1000, 980, 'compress');
            INSERT INTO stage_stats VALUES
                ('download', 5, 0, 0, 0, 3, 0, 1),
                ('compress', 4, 2, 0, 0, 2, 500, 1),
                ('upload', 7, 0, 0, 7, 1, 0, 1);
        """)
        manager = self.make_manager(connection)
        manager._loaded = True
        manager._cache = {"chat_ids": [10, 20]}
        try:
            await manager.delete_chat_completely(10)
            cursor = await connection.execute(
                "SELECT stage, processed, skipped, success, failed, saved_bytes "
                "FROM stage_stats ORDER BY stage"
            )
            self.assertEqual(
                [
                    (row["stage"], row["processed"], row["skipped"], row["success"],
                     row["failed"], row["saved_bytes"])
                    for row in await cursor.fetchall()
                ],
                [
                    ("compress", 3, 1, 0, 1, 400),
                    ("download", 5, 0, 0, 1, 0),
                    ("upload", 5, 0, 5, 1, 0),
                ],
            )
            cursor = await connection.execute(
                "SELECT COUNT(*) FROM file_errors WHERE chat_id=10"
            )
            self.assertEqual((await cursor.fetchone())[0], 0)
            cursor = await connection.execute(
                "SELECT value FROM settings WHERE key='chat_ids'"
            )
            self.assertEqual(json.loads((await cursor.fetchone())["value"]), [20])
        finally:
            await connection.close()

    async def test_reselecting_one_error_file_decrements_chat_error_count(self):
        connection = await aiosqlite.connect(":memory:")
        connection.row_factory = aiosqlite.Row
        await connection.executescript("""
            CREATE TABLE files (
                chat_id INTEGER, message_id INTEGER, state INTEGER,
                PRIMARY KEY (chat_id, message_id)
            );
            CREATE TABLE queue_items (
                key TEXT PRIMARY KEY, status TEXT, attempts INTEGER,
                last_error TEXT, last_attempt_time REAL, updated_at REAL
            );
            CREATE TABLE queue_retry (key TEXT PRIMARY KEY);
            CREATE TABLE queue_processing (key TEXT PRIMARY KEY);
            CREATE TABLE active_progress (key TEXT PRIMARY KEY);
            CREATE TABLE chat_stats (chat_id INTEGER PRIMARY KEY, errors INTEGER);
            INSERT INTO files VALUES (10, 101, 4);
            INSERT INTO queue_items VALUES ('10:101', 'failed', 3, 'error', 1, 1);
            INSERT INTO queue_retry VALUES ('10:101');
            INSERT INTO queue_processing VALUES ('10:101');
            INSERT INTO active_progress VALUES ('10:101');
            INSERT INTO chat_stats VALUES (10, 1);
        """)
        manager = self.make_manager(connection)
        try:
            self.assertEqual(
                await manager.toggle_file_selected(10, 1, 101),
                database.STATE_SELECTED,
            )
            cursor = await connection.execute(
                "SELECT errors FROM chat_stats WHERE chat_id=10"
            )
            self.assertEqual((await cursor.fetchone())["errors"], 0)
            cursor = await connection.execute(
                "SELECT status, attempts, last_error FROM queue_items WHERE key='10:101'"
            )
            self.assertEqual(
                tuple(await cursor.fetchone()),
                (database.STATUS_PENDING_CHECK, 0, None),
            )
        finally:
            await connection.close()

    async def test_reselecting_uploaded_or_skipped_file_resets_queue_and_cache(self):
        connection = await aiosqlite.connect(":memory:")
        connection.row_factory = aiosqlite.Row
        await connection.executescript("""
            CREATE TABLE files (
                chat_id INTEGER, message_id INTEGER, state INTEGER, md5 TEXT,
                force_overwrite INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (chat_id, message_id)
            );
            CREATE TABLE queue_items (
                key TEXT PRIMARY KEY, status TEXT, attempts INTEGER,
                last_error TEXT, last_attempt_time REAL,
                local_path TEXT, compressed_path TEXT, updated_at REAL
            );
            CREATE TABLE queue_retry (key TEXT PRIMARY KEY);
            CREATE TABLE queue_processing (key TEXT PRIMARY KEY);
            CREATE TABLE active_progress (key TEXT PRIMARY KEY);
            INSERT INTO files (chat_id, message_id, state, md5) VALUES (10, 101, 2, 'uploaded-md5');
            INSERT INTO files (chat_id, message_id, state, md5) VALUES (10, 102, 3, 'skipped-md5');
            INSERT INTO queue_items VALUES
                ('10:101', 'completed', 2, NULL, 123, '/tmp/old-101', '/tmp/old-101-c', 123),
                ('10:102', 'completed', 1, NULL, 123, '/tmp/old-102', '/tmp/old-102-c', 123);
            INSERT INTO queue_retry VALUES ('10:101');
            INSERT INTO queue_retry VALUES ('10:102');
        """)
        manager = self.make_manager(connection)

        try:
            self.assertEqual(await manager.toggle_file_selected(10, 1, 101), database.STATE_SELECTED)
            self.assertEqual(await manager.toggle_file_selected(10, 1, 102), database.STATE_SELECTED)

            cursor = await connection.execute(
                "SELECT message_id, state, md5, force_overwrite FROM files ORDER BY message_id"
            )
            self.assertEqual(
                [tuple(row) for row in await cursor.fetchall()],
                [
                    (101, database.STATE_SELECTED, None, 1),
                    (102, database.STATE_SELECTED, None, 1),
                ],
            )
            cursor = await connection.execute(
                "SELECT key, status, attempts, last_error, local_path, compressed_path "
                "FROM queue_items ORDER BY key"
            )
            self.assertEqual(
                [tuple(row) for row in await cursor.fetchall()],
                [
                    ('10:101', database.STATUS_PENDING_CHECK, 0, None, '', ''),
                    ('10:102', database.STATUS_PENDING_CHECK, 0, None, '', ''),
                ],
            )
            cursor = await connection.execute("SELECT COUNT(*) FROM queue_retry")
            self.assertEqual((await cursor.fetchone())[0], 0)
        finally:
            await connection.close()

    async def test_remaining_files_ignores_individually_deselected_files(self):
        connection = await aiosqlite.connect(":memory:")
        await connection.executescript("""
            CREATE TABLE topics (
                chat_id INTEGER, topic_id INTEGER, is_selected INTEGER,
                PRIMARY KEY (chat_id, topic_id)
            );
            CREATE TABLE files (
                chat_id INTEGER, topic_id INTEGER, message_id INTEGER, state INTEGER
            );
            INSERT INTO topics VALUES (10, 1, 1);
            INSERT INTO files VALUES (10, 1, 101, 5);
            INSERT INTO files VALUES (10, 1, 102, 0);
        """)
        manager = object.__new__(DatabaseManager)

        async def execute(sql, params=()):
            return await connection.execute(sql, params)

        manager.execute = execute
        try:
            # UNLOADED and NEW files are not queued by _add_selected_files_batch.
            self.assertFalse(await manager.has_selected_files_remaining([10]))
            self.assertFalse(await manager.has_selected_files_remaining())

            await connection.execute(
                "UPDATE files SET state = ? WHERE message_id = 102",
                (database.STATE_SELECTED,),
            )
            await connection.commit()
            self.assertTrue(await manager.has_selected_files_remaining([10]))
            self.assertTrue(await manager.has_selected_files_remaining())

            # Once the user deselects the only remaining file, the session can finish.
            await connection.execute(
                "UPDATE files SET state = ? WHERE message_id = 102",
                (database.STATE_UNLOADED,),
            )
            await connection.commit()
            self.assertFalse(await manager.has_selected_files_remaining([10]))
        finally:
            await connection.close()

    async def test_commit_failure_rolls_back_and_propagates(self):
        connection = FakeConnection(fail_commit=True)
        manager = self.make_manager(connection)
        operation = AsyncMock(return_value="written")

        with self.assertRaisesRegex(sqlite3.OperationalError, "disk I/O"):
            await manager._with_transaction(operation)

        operation.assert_awaited_once()
        self.assertIn("ROLLBACK", connection.calls)

    async def test_cancellation_rolls_back_transaction(self):
        connection = FakeConnection()
        manager = self.make_manager(connection)

        async def cancel_operation(_connection):
            raise asyncio.CancelledError()

        with self.assertRaises(asyncio.CancelledError):
            await manager._with_transaction(cancel_operation)

        self.assertIn("ROLLBACK", connection.calls)

    async def test_chat_ids_refresh_after_external_web_panel_change(self):
        class Cursor:
            async def fetchone(self):
                return {"value": json.dumps([101, 202])}

        manager = object.__new__(DatabaseManager)
        manager._loaded = True
        manager._cache = {"chat_ids": [1, 2]}
        manager.execute = AsyncMock(return_value=Cursor())
        manager._save_key = AsyncMock()

        chat_ids = await manager.get_chat_ids()

        self.assertEqual(chat_ids, [101, 202])
        self.assertEqual(manager._cache["chat_ids"], [101, 202])

    async def test_windows_refresh_after_external_web_panel_change(self):
        class Cursor:
            async def fetchone(self):
                return {"value": json.dumps([{"start": "10:00", "end": "18:00"}])}

        manager = object.__new__(DatabaseManager)
        manager._loaded = True
        manager._cache = {"windows": [{"start": "01:00", "end": "02:00"}]}
        manager.execute = AsyncMock(return_value=Cursor())

        windows = await manager.get_windows()

        self.assertEqual(windows, [{"start": "10:00", "end": "18:00"}])
        self.assertEqual(manager._cache["windows"], windows)

    async def test_heartbeat_uses_updated_at_for_long_running_workers(self):
        connection = await aiosqlite.connect(":memory:")
        connection.row_factory = aiosqlite.Row
        await connection.executescript("""
            CREATE TABLE queue_processing (
                key TEXT PRIMARY KEY, started_at REAL, updated_at REAL
            );
            CREATE TABLE active_progress (key TEXT PRIMARY KEY, updated_at REAL);
            INSERT INTO queue_processing VALUES ('10:101', 100, 990);
        """)
        manager = self.make_manager(connection)
        try:
            with patch("database.time.time", return_value=1000):
                self.assertEqual(await manager.get_heartbeat_age(100), 10)
        finally:
            await connection.close()

    async def test_get_all_stats_uses_one_consistent_aggregate_query(self):
        connection = await aiosqlite.connect(":memory:")
        connection.row_factory = aiosqlite.Row
        await connection.executescript("""
            CREATE TABLE files (state INTEGER);
            INSERT INTO files VALUES
                (2), (2), (0), (4), (1), (1), (3), (5), (5), (5);
        """)
        manager = self.make_manager(connection)
        try:
            self.assertEqual(await manager.get_all_stats(), {
                "total_files": 10,
                "uploaded": 2,
                "new_files": 1,
                "error_files": 1,
                "selected_files": 2,
                "skipped_files": 1,
                "unloaded_files": 3,
                "pending": 6,
            })
        finally:
            await connection.close()

    async def test_queue_insertion_uses_file_types_changed_by_web_panel(self):
        connection = await aiosqlite.connect(":memory:")
        connection.row_factory = aiosqlite.Row
        await connection.executescript("""
            CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT, updated_at REAL);
            CREATE TABLE queue_items (
                key TEXT PRIMARY KEY, chat_id INTEGER, message_id INTEGER,
                topic_id INTEGER, filename TEXT, remote_dir TEXT, local_path TEXT,
                compressed_path TEXT, file_size INTEGER, file_type TEXT,
                status TEXT, attempts INTEGER, max_attempts INTEGER,
                last_error TEXT, last_attempt_time REAL, created_at REAL,
                updated_at REAL, metadata TEXT, file_info TEXT
            );
            INSERT INTO settings VALUES ('file_types', '{"video":[".mp4"]}', 1);
        """)
        manager = self.make_manager(connection)
        manager._loaded = True
        manager._cache = {"file_types": {"photo": [".jpg"]}}
        try:
            self.assertTrue(await manager.add_queue_item({
                "chat_id": 10,
                "message_id": 101,
                "filename": "clip.mp4",
                "remote_dir": "/",
                "status": database.STATUS_PENDING_CHECK,
            }))
            cursor = await connection.execute(
                "SELECT file_type FROM queue_items WHERE key='10:101'"
            )
            self.assertEqual((await cursor.fetchone())["file_type"], "video")
        finally:
            await connection.close()

    async def test_clear_windows_updates_cache_only_after_database_save(self):
        manager = object.__new__(DatabaseManager)
        manager.ensure_loaded = AsyncMock()
        manager._cache = {
            "windows": [{"start": "09:00", "end": "10:00"}]
        }
        manager._save_key = AsyncMock(side_effect=RuntimeError("database unavailable"))

        with self.assertRaisesRegex(RuntimeError, "database unavailable"):
            await manager.clear_windows()

        self.assertEqual(
            manager._cache["windows"],
            [{"start": "09:00", "end": "10:00"}],
        )
        manager._save_key.assert_awaited_once_with("windows", [])

        manager._save_key = AsyncMock()
        await manager.clear_windows()
        self.assertEqual(manager._cache["windows"], [])
        manager._save_key.assert_awaited_once_with("windows", [])

    async def test_concurrent_settings_mutations_do_not_overwrite_each_other(self):
        with tempfile.TemporaryDirectory() as directory:
            db_path = str(Path(directory) / "settings.db")
            initial = await aiosqlite.connect(db_path)
            await initial.execute(
                "CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT, updated_at REAL)"
            )
            await initial.executemany(
                "INSERT INTO settings (key, value, updated_at) VALUES (?, ?, 0)",
                [
                    ("chat_ids", json.dumps([1, 2])),
                    ("windows", json.dumps([
                        {"start": "09:00", "end": "10:00"},
                        {"start": "11:00", "end": "12:00"},
                    ])),
                ],
            )
            await initial.commit()
            await initial.close()

            async def make_manager():
                connection = await aiosqlite.connect(db_path, timeout=5)
                connection.row_factory = aiosqlite.Row
                await connection.execute("PRAGMA busy_timeout=5000")
                manager = object.__new__(DatabaseManager)
                manager._write_lock = asyncio.Lock()
                manager._cache = {}
                manager.ensure_loaded = AsyncMock()
                manager.get_connection = AsyncMock(return_value=connection)
                return manager, connection

            first, first_connection = await make_manager()
            second, second_connection = await make_manager()
            try:
                await asyncio.gather(
                    first.remove_chat_id(1),
                    second.add_chat_id(3),
                    first.remove_window(0),
                    second.add_window("13:00", "14:00"),
                )

                verify = await aiosqlite.connect(db_path)
                try:
                    cursor = await verify.execute(
                        "SELECT key, value FROM settings WHERE key IN ('chat_ids', 'windows')"
                    )
                    values = {row[0]: json.loads(row[1]) for row in await cursor.fetchall()}
                finally:
                    await verify.close()

                self.assertEqual(values["chat_ids"], [2, 3])
                self.assertEqual(values["windows"], [
                    {"start": "11:00", "end": "12:00"},
                    {"start": "13:00", "end": "14:00"},
                ])
            finally:
                await first_connection.close()
                await second_connection.close()


if __name__ == "__main__":
    unittest.main()

class QueueJsonRecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def test_queue_json_fields_recover_from_malformed_or_non_object_values(self):
        for value in ("{broken", "[]", '"text"', "null", None, ""):
            with self.subTest(value=value):
                self.assertEqual(
                    DatabaseManager._decode_json_object(value, "metadata", "10:101"),
                    {},
                )

        self.assertEqual(
            DatabaseManager._decode_json_object('{"force_overwrite": true}', "metadata", "10:101"),
            {"force_overwrite": True},
        )

    async def test_get_queue_item_decodes_each_json_field_safely(self):
        class Cursor:
            async def fetchone(self):
                return {
                    "key": "10:101",
                    "metadata": "{broken",
                    "file_info": '{"file_id": "abc"}',
                }

        manager = object.__new__(DatabaseManager)
        manager.execute = AsyncMock(return_value=Cursor())

        item = await manager.get_queue_item("10:101")

        self.assertEqual(item["metadata"], {})
        self.assertEqual(item["file_info"], {"file_id": "abc"})

    async def test_get_active_items_decodes_corrupt_json_without_failing(self):
        class Cursor:
            async def fetchall(self):
                return [{
                    "key": "10:101",
                    "metadata": "not-json",
                    "file_info": "[]",
                }]

        manager = object.__new__(DatabaseManager)
        manager.execute = AsyncMock(return_value=Cursor())

        items = await manager.get_active_items()

        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["metadata"], {})
        self.assertEqual(items[0]["file_info"], {})


class ChatIdNormalizationTests(unittest.TestCase):
    def test_normalize_chat_ids_accepts_integers_and_legacy_integer_strings(self):
        self.assertEqual(
            DatabaseManager._normalize_chat_ids(
                [123, "-100123", " 456 ", 123, "-100123", "+789"]
            ),
            [123, -100123, 456, 789],
        )

    def test_normalize_chat_ids_rejects_booleans_floats_and_other_values(self):
        self.assertEqual(
            DatabaseManager._normalize_chat_ids(
                [True, False, 12.0, 12.7, None, [], {}, "12.5", "bad", ""]
            ),
            [],
        )

    def test_normalize_chat_ids_rejects_non_list_settings(self):
        for value in (None, {}, "123", 123):
            with self.subTest(value=value):
                self.assertEqual(DatabaseManager._normalize_chat_ids(value), [])


class ChatIdQueryNormalizationTests(unittest.IsolatedAsyncioTestCase):
    async def test_chat_overview_ignores_invalid_ids_without_querying_database(self):
        manager = object.__new__(DatabaseManager)
        manager._with_read_snapshot = AsyncMock()

        result = await manager.get_chats_overview([True, 12.7, None])

        self.assertEqual(result, [])
        manager._with_read_snapshot.assert_not_awaited()

    async def test_select_new_files_uses_strict_chat_id_normalization(self):
        manager = object.__new__(DatabaseManager)
        manager._with_transaction = AsyncMock(return_value=[])

        result = await manager.select_new_files_in_selected_topics(
            [True, 12.7, None]
        )

        self.assertEqual(result, [])
        manager._with_transaction.assert_awaited_once()


class SettingsJsonValidationTests(unittest.IsolatedAsyncioTestCase):
    async def test_load_settings_rejects_valid_json_with_wrong_types(self):
        class Cursor:
            async def fetchall(self):
                return [
                    {"key": "paths", "value": "[]"},
                    {"key": "download", "value": '"wrong type"'},
                    {"key": "upload", "value": "null"},
                    {"key": "compression", "value": "{}"},
                    {"key": "queue", "value": "[]"},
                    {"key": "telegram_client", "value": "{broken"},
                    {"key": "file_types", "value": "false"},
                    {"key": "chat_ids", "value": "{}"},
                    {"key": "windows", "value": '"not a list"'},
                    {"key": "auto_backup_enabled", "value": '"false"'},
                ]

        manager = object.__new__(DatabaseManager)
        manager.execute = AsyncMock(return_value=Cursor())

        await manager._load_settings()

        self.assertEqual(manager._cache["paths"], DatabaseManager.DEFAULT_PATHS)
        self.assertEqual(manager._cache["download"], DatabaseManager.DEFAULT_DOWNLOAD)
        self.assertEqual(manager._cache["upload"], DatabaseManager.DEFAULT_UPLOAD)
        self.assertEqual(manager._cache["queue"], DatabaseManager.DEFAULT_QUEUE)
        self.assertEqual(manager._cache["telegram_client"], DatabaseManager.DEFAULT_TELEGRAM_CLIENT)
        self.assertEqual(manager._cache["file_types"], DatabaseManager.DEFAULT_FILE_TYPES)
        self.assertEqual(manager._cache["chat_ids"], [])
        self.assertEqual(manager._cache["windows"], [])
        self.assertIs(manager._cache["auto_backup_enabled"], False)

    async def test_invalid_auto_setting_does_not_enable_scheduler(self):
        manager = object.__new__(DatabaseManager)
        manager._get_setting_value = AsyncMock(return_value="false")

        self.assertFalse(await manager.is_auto_enabled())

    async def test_download_dir_rejects_invalid_values(self):
        invalid_values = (123, "", "   ", "../outside", ".", "/", "bad" + chr(0) + "path", "x" * 513)
        for value in invalid_values:
            with self.subTest(value=value):
                manager = object.__new__(DatabaseManager)
                manager._get_setting_value = AsyncMock(
                    return_value={"download_dir": value}
                )
                self.assertEqual(await manager.get_download_dir(), "downloads")

    async def test_download_dir_allows_absolute_custom_directory(self):
        with tempfile.TemporaryDirectory() as directory:
            manager = object.__new__(DatabaseManager)
            manager._get_setting_value = AsyncMock(
                return_value={"download_dir": str(Path(directory) / "downloads")}
            )
            self.assertEqual(
                await manager.get_download_dir(),
                str(Path(directory) / "downloads"),
            )

    async def test_download_dir_expands_home_directory(self):
        with tempfile.TemporaryDirectory() as home:
            with patch.dict("os.environ", {"HOME": home}):
                manager = object.__new__(DatabaseManager)
                manager._get_setting_value = AsyncMock(
                    return_value={"download_dir": "~/custom-downloads"}
                )
                self.assertEqual(
                    await manager.get_download_dir(),
                    str(Path(home) / "custom-downloads"),
                )


class AppStateJsonValidationTests(unittest.IsolatedAsyncioTestCase):
    async def test_get_app_state_uses_default_for_malformed_or_wrong_type_values(self):
        class Cursor:
            def __init__(self, value):
                self.value = value

            async def fetchone(self):
                return {"value": self.value}

        manager = object.__new__(DatabaseManager)
        for value in ("{broken", '"123"', "[]", "null"):
            with self.subTest(value=value):
                manager.execute = AsyncMock(return_value=Cursor(value))
                self.assertEqual(await manager.get_app_state("start_time", 0), 0)

        manager.execute = AsyncMock(return_value=Cursor("123"))
        self.assertEqual(await manager.get_app_state("start_time", 0), 123)

    async def test_get_app_state_without_typed_default_preserves_valid_values(self):
        class Cursor:
            async def fetchone(self):
                return {"value": "123"}

        manager = object.__new__(DatabaseManager)
        manager.execute = AsyncMock(return_value=Cursor())

        self.assertEqual(await manager.get_app_state("report_chat_id"), 123)


class StatusSnapshotJsonValidationTests(unittest.TestCase):
    def test_status_number_rejects_booleans_non_numbers_and_non_finite_values(self):
        for value in (True, False, "123", None, float("nan"), float("inf")):
            with self.subTest(value=value):
                self.assertEqual(DatabaseManager._status_number(value, 99), 99)

        self.assertEqual(DatabaseManager._status_number(123), 123)
        self.assertEqual(DatabaseManager._status_number(12.5), 12.5)

    def test_status_counters_accept_only_non_negative_integers(self):
        for value in (True, False, -1, 1.5, "12", None, []):
            with self.subTest(value=value):
                self.assertEqual(DatabaseManager._status_counter(value), 0)

        self.assertEqual(DatabaseManager._status_counter(12), 12)

    def test_auto_enabled_requires_an_actual_boolean_true(self):
        for value in ("false", "true", 1, 0, None, []):
            with self.subTest(value=value):
                self.assertFalse(DatabaseManager._is_auto_enabled(value))

        self.assertTrue(DatabaseManager._is_auto_enabled(True))
        self.assertFalse(DatabaseManager._is_auto_enabled(False))


class FileTypeSettingsValidationTests(unittest.IsolatedAsyncioTestCase):
    async def test_get_file_types_validates_nested_extension_lists(self):
        manager = object.__new__(DatabaseManager)
        manager._get_setting_value = AsyncMock(return_value={
            "photo": [".jpg", 123, None],
            "video": "not-a-list",
            "audio": [],
        })

        file_types = await manager.get_file_types()

        self.assertEqual(file_types["photo"], [".jpg"])
        self.assertEqual(file_types["video"], DatabaseManager.DEFAULT_FILE_TYPES["video"])
        self.assertEqual(file_types["audio"], [])
        self.assertEqual(file_types["document"], DatabaseManager.DEFAULT_FILE_TYPES["document"])

    async def test_is_photo_ignores_malformed_extension_entries(self):
        manager = object.__new__(DatabaseManager)
        manager.get_file_types = AsyncMock(return_value={"photo": [".jpg"]})

        self.assertTrue(await manager.is_photo("image.jpg"))
        self.assertFalse(await manager.is_photo("video.mp4"))
