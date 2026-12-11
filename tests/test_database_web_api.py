import asyncio
import json
import unittest
from unittest.mock import AsyncMock, patch

import aiosqlite
import database
from database import DatabaseManager


class DatabaseWebApiTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.connection = await aiosqlite.connect(":memory:")
        self.connection.row_factory = aiosqlite.Row
        await self.connection.executescript(database.DB_SCHEMA)
        self.manager = DatabaseManager.__new__(DatabaseManager)
        self.manager._write_lock = asyncio.Lock()
        self.manager._loaded = True
        self.manager._cache = {}
        self.manager.ensure_loaded = AsyncMock()
        self.manager.get_connection = AsyncMock(return_value=self.connection)

    async def asyncTearDown(self):
        await self.connection.close()

    async def test_settings_updates_merge_existing_group_fields_atomically(self):
        await self.connection.execute(
            "INSERT INTO settings (key, value, updated_at) VALUES (?, ?, ?)",
            ("upload", json.dumps({"base_path": "/old", "legacy_option": 7}), 1),
        )
        await self.connection.commit()

        saved = await self.manager.update_settings_groups({
            "upload": {"base_path": "/new", "upload_timeout": 90}
        })

        self.assertEqual(saved["upload"], {
            "base_path": "/new", "legacy_option": 7, "upload_timeout": 90
        })
        cursor = await self.connection.execute(
            "SELECT value FROM settings WHERE key='upload'"
        )
        persisted = json.loads((await cursor.fetchone())["value"])
        self.assertEqual(persisted, saved["upload"])

    async def test_auto_setting_toggle_is_atomic_and_updates_cache(self):
        await self.connection.execute(
            "INSERT INTO settings (key, value, updated_at) VALUES (?, ?, ?)",
            ("auto_backup_enabled", "true", 1),
        )
        await self.connection.commit()

        self.assertFalse(await self.manager.toggle_auto_enabled())
        self.assertFalse(self.manager._cache["auto_backup_enabled"])
        self.assertTrue(await self.manager.toggle_auto_enabled())
        self.assertTrue(self.manager._cache["auto_backup_enabled"])

    async def test_shared_status_and_web_queries_use_one_database_manager(self):
        await self.connection.executescript("""
            INSERT INTO topics (chat_id, topic_id, topic_name, is_selected)
            VALUES (123, 0, 'General', 1);
            INSERT INTO files (chat_id, topic_id, message_id, filename, file_type, size, state, timestamp)
            VALUES
                (123, 0, 10, 'uploaded.jpg', 'photo', 100, 2, 10),
                (123, 0, 11, 'pending.jpg', 'photo', 200, 4, 11);
            INSERT INTO chat_names (chat_id, name) VALUES (123, 'Test chat');
            INSERT INTO chat_stats (chat_id, total, uploaded, uploaded_bytes)
            VALUES (123, 2, 1, 100);
            INSERT INTO stage_stats (stage, processed, saved_bytes)
            VALUES ('compress', 1, 50);
            INSERT INTO settings (key, value, updated_at) VALUES
                ('chat_ids', '[123]', 1),
                ('windows', '[]', 1),
                ('auto_backup_enabled', 'false', 1);
            INSERT INTO app_state (key, value, updated_at) VALUES
                ('session_stats', '{"uploaded":1,"downloaded":2,"compressed":3,"checked":4,"skipped":5}', 1),
                ('selected_snapshot', '1', 1);
            INSERT INTO queue_items
                (key, chat_id, message_id, topic_id, filename, remote_dir, local_path,
                 compressed_path, file_size, file_type, status, created_at, updated_at,
                 metadata, file_info)
            VALUES
                ('123:11', 123, 11, 0, 'pending.jpg', '', '', '', 200, 'photo',
                 'pending_check', 11, 11, '{}', '{}');
            INSERT INTO history (timestamp, chat_id, message_id, filename, status, size)
            VALUES (11, 123, 11, 'pending.jpg', 'queued', 200);
            INSERT INTO file_errors (timestamp, chat_id, message_id, filename, stage, error)
            VALUES (12, 123, 11, 'pending.jpg', 'download', 'test error');
            INSERT INTO system_errors (timestamp, component, error, details)
            VALUES (13, 'test', 'test error', '{}');
        """)
        await self.connection.commit()

        with patch("database._is_main_process_alive", return_value=False):
            status = await self.manager.generate_status_snapshot()

        self.assertEqual(status["summary"]["total_files"], 2)
        self.assertEqual(status["summary"]["uploaded"], 1)
        self.assertEqual(status["summary"]["downloaded"], 2)
        self.assertEqual(status["chat_names"]["123"], "Test chat")
        await self.connection.executemany(
            "INSERT INTO chat_stats (chat_id, uploaded) VALUES (?, ?)",
            [(124, 1), (125, 1)],
        )
        await self.connection.commit()
        with patch("database._is_main_process_alive", return_value=False):
            status = await self.manager.generate_status_snapshot()
        self.assertEqual(
            [item["chat_id"] for item in status["web"]["chat_stats_all"][:3]],
            [125, 124, 123],
        )
        self.assertEqual(status["topics_status"]["123"][0]["uploaded"], 1)
        self.assertEqual(status["web"]["file_counts"]["total"], 2)
        self.assertEqual(status["web"]["file_err_count"], 1)
        self.assertEqual(status["web"]["sys_err_count"], 1)

        queue_page = await self.manager.get_queue_page(1, 50)
        self.assertEqual(queue_page["total"], 1)
        self.assertEqual(queue_page["items"][0]["key"], "123:11")
        self.assertEqual(queue_page["status_counts"]["pending_check"], 1)

        topic_page = await self.manager.get_topic_files_page(
            123, 0, status_filter="uploaded"
        )
        self.assertEqual(topic_page["total"], 1)
        self.assertEqual(topic_page["files"][0]["message_id"], 10)
        self.assertEqual(topic_page["stats"]["total"], 2)
        self.assertEqual(topic_page["chat_name"], "Test chat")

        history = await self.manager.get_history_page(1, 50)
        self.assertEqual(history["total"], 1)
        self.assertEqual(history["items"][0]["status"], "queued")

        errors = await self.manager.get_error_lists()
        self.assertEqual(len(errors["file_errors"]), 1)
        self.assertEqual(len(errors["system_errors"]), 1)

        chat = await self.manager.get_chat_detail(123)
        self.assertEqual(chat["name"], "Test chat")
        self.assertEqual(chat["topics"][0]["files_count"], 2)
        chats = await self.manager.get_chats_overview([123])
        self.assertEqual(chats[0]["topics_count"], 1)
        self.assertEqual(chats[0]["stats"]["uploaded"], 1)


    async def test_status_handles_null_file_states_and_empty_topics(self):
        await self.connection.executescript("""
            INSERT INTO topics (chat_id, topic_id, topic_name, is_selected)
            VALUES (123, 0, 'General', 1), (123, 1, 'Empty topic', 0);
            INSERT INTO files (chat_id, topic_id, message_id, filename, file_type, size, state)
            VALUES (123, 0, 10, 'unknown.jpg', 'photo', 100, NULL);
            INSERT INTO settings (key, value, updated_at) VALUES ('chat_ids', '[123]', 1);
        """)
        await self.connection.commit()

        with patch("database._is_main_process_alive", return_value=False):
            status = await self.manager.generate_status_snapshot()

        self.assertEqual(status["summary"]["total_files"], 1)
        self.assertEqual(status["web"]["file_counts"]["total"], 1)
        self.assertEqual(status["web"]["file_counts"]["uploaded"], 0)

        details = await self.manager.get_chat_detail(123)
        empty_topic = next(topic for topic in details["topics"] if topic["topic_id"] == 1)
        self.assertEqual(empty_topic["files_count"], 0)
        self.assertEqual(empty_topic["uploaded_count"], 0)
        self.assertEqual(empty_topic["selected_count"], 0)
        self.assertEqual(empty_topic["error_count"], 0)


    async def test_paginated_queries_use_unique_tie_breakers(self):
        await self.connection.executescript("""
            INSERT INTO queue_items (key, created_at, status) VALUES
                ('queue-a', 100, 'pending_check'),
                ('queue-b', 100, 'pending_check');
            INSERT INTO history (timestamp, status) VALUES
                (100, 'history-1'),
                (100, 'history-2'),
                (100, 'history-3'),
                (100, 'history-4');
            INSERT INTO files
                (chat_id, topic_id, message_id, filename, size, timestamp)
            VALUES
                (123, 0, 10, 'same.jpg', 100, 100),
                (123, 0, 20, 'same.jpg', 100, 100);
        """)
        await self.connection.commit()

        queue_first = await self.manager.get_queue_page(1, 1)
        queue_second = await self.manager.get_queue_page(2, 1)
        self.assertEqual(
            [queue_first["items"][0]["key"], queue_second["items"][0]["key"]],
            ["queue-b", "queue-a"],
        )

        history_first = await self.manager.get_history_page(1, 1)
        history_second = await self.manager.get_history_page(2, 1)
        self.assertEqual(
            [history_first["items"][0]["id"], history_second["items"][0]["id"]],
            [4, 3],
        )

        files_first = await self.manager.get_topic_files_page(123, 0, sort_by="name", page=1, per_page=1)
        files_second = await self.manager.get_topic_files_page(123, 0, sort_by="name", page=2, per_page=1)
        self.assertEqual(
            [item["message_id"] for item in files_first["files"] + files_second["files"]],
            [20, 10],
        )


    async def test_recent_lists_and_queue_claims_have_stable_tie_breakers(self):
        await self.connection.executescript("""
            INSERT INTO queue_items (key, created_at, status) VALUES
                ('queue-b', 100, 'pending_check'),
                ('queue-a', 100, 'pending_check');
            INSERT INTO history (timestamp, status) VALUES
                (100, 'history-1'),
                (100, 'history-2');
            INSERT INTO file_errors (timestamp, error) VALUES
                (100, 'file-error-1'),
                (100, 'file-error-2');
            INSERT INTO system_errors (timestamp, component, error) VALUES
                (100, 'component', 'system-error-1'),
                (100, 'component', 'system-error-2');
        """)
        await self.connection.commit()

        claimed = await self.manager.claim_next_queue_item(
            "pending_check", "worker-1", "download"
        )
        self.assertEqual(claimed, "queue-a")

        history = await self.manager.get_history(limit=2)
        self.assertEqual([item["id"] for item in history], [2, 1])

        file_errors = await self.manager.get_file_errors(limit=2)
        self.assertEqual([item["id"] for item in file_errors], [2, 1])

        system_errors = await self.manager.get_system_errors(limit=2)
        self.assertEqual([item["id"] for item in system_errors], [2, 1])


    async def test_error_views_and_chat_counts_use_current_file_error_states(self):
        await self.connection.executescript("""
            INSERT INTO topics (chat_id, topic_id, topic_name)
            VALUES (321, 0, 'General');
            INSERT INTO chat_names (chat_id, name) VALUES (321, 'Error chat');
            INSERT INTO chat_stats (chat_id, total, errors)
            VALUES (321, 3, 0);
            INSERT INTO settings (key, value, updated_at)
            VALUES ('chat_ids', '[321]', 1);
            INSERT INTO files
                (chat_id, topic_id, message_id, filename, file_type, size, state, last_error, timestamp)
            VALUES
                (321, 0, 1, 'failed.txt', 'document', 100, 4, 'upload failed', 100),
                (321, 0, 2, 'ok.txt', 'document', 100, 2, NULL, 101),
                (321, 0, 3, 'pending.txt', 'document', 100, 5, NULL, 102);
            INSERT INTO queue_items
                (key, chat_id, message_id, topic_id, filename, status, last_error, updated_at)
            VALUES ('321:1', 321, 1, 0, 'failed.txt', 'failed', 'queue upload failed', 200);
            INSERT INTO history
                (timestamp, chat_id, topic_id, message_id, filename, status, stage, error)
            VALUES (190, 321, 0, 1, 'failed.txt', 'failed', 'upload', 'history upload failed');
        """)
        await self.connection.commit()

        errors = await self.manager.get_error_lists()
        self.assertEqual(len(errors["file_errors"]), 1)
        self.assertEqual(errors["file_errors"][0]["filename"], "failed.txt")
        self.assertEqual(errors["file_errors"][0]["chat_name"], "Error chat")
        self.assertEqual(errors["file_errors"][0]["stage"], "upload")
        self.assertEqual(errors["file_errors"][0]["error"], "history upload failed")

        chats = await self.manager.get_chats_overview([321])
        self.assertEqual(chats[0]["stats"]["errors"], 1)
        details = await self.manager.get_chat_detail(321)
        self.assertEqual(details["stats"]["errors"], 1)
        self.assertEqual(details["topics"][0]["error_count"], 1)
        with patch("database._is_main_process_alive", return_value=False):
            snapshot = await self.manager.generate_status_snapshot()
        self.assertEqual(snapshot["web"]["chat_overview"][0]["errors"], 1)
        self.assertEqual(snapshot["web"]["chat_stats_all"][0]["errors"], 1)
        self.assertEqual(snapshot["web"]["file_err_count"], 1)
        self.assertEqual(snapshot["web"]["file_counts"]["errors"], 1)


    async def test_clear_errors_resets_failed_files_without_requeueing(self):
        await self.connection.executescript("""
            INSERT INTO files
                (chat_id, topic_id, message_id, filename, file_type, size, state, attempts, last_error, timestamp)
            VALUES
                (123, 0, 51, 'failed.txt', 'document', 100, 4, 3, 'upload failed', 10),
                (123, 0, 52, 'ok.txt', 'document', 100, 2, 0, NULL, 11);
            INSERT INTO chat_stats (chat_id, total, errors) VALUES (123, 2, 1);
            INSERT INTO queue_items
                (key, chat_id, message_id, topic_id, filename, status, created_at, updated_at)
            VALUES ('123:51', 123, 51, 0, 'failed.txt', 'failed', 10, 10);
            INSERT INTO file_errors (timestamp, chat_id, message_id, filename, stage, error)
            VALUES (10, 123, 51, 'failed.txt', 'upload', 'upload failed');
            INSERT INTO system_errors (timestamp, component, error, details)
            VALUES (10, 'test', 'system failed', '{}');
        """)
        await self.connection.commit()

        reset_count = await self.manager.clear_errors()

        self.assertEqual(reset_count, 1)
        cursor = await self.connection.execute(
            "SELECT state, attempts, last_error FROM files WHERE message_id = 51"
        )
        file_row = await cursor.fetchone()
        self.assertEqual(file_row["state"], database.STATE_UNLOADED)
        self.assertEqual(file_row["attempts"], 0)
        self.assertIsNone(file_row["last_error"])
        cursor = await self.connection.execute(
            "SELECT COUNT(*) AS count FROM queue_items WHERE key = '123:51'"
        )
        self.assertEqual((await cursor.fetchone())["count"], 0)
        cursor = await self.connection.execute(
            "SELECT errors FROM chat_stats WHERE chat_id = 123"
        )
        self.assertEqual((await cursor.fetchone())["errors"], 0)
        cursor = await self.connection.execute(
            "SELECT (SELECT COUNT(*) FROM file_errors) + "
            "(SELECT COUNT(*) FROM system_errors) AS count"
        )
        self.assertEqual((await cursor.fetchone())["count"], 0)


if __name__ == "__main__":
    unittest.main()
