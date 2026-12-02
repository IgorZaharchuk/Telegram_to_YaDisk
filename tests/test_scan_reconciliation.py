import asyncio
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from database import DatabaseManager, STATE_UPLOADED, STATE_UNLOADED, STATUS_PENDING_CHECK
from telegram_client import _remove_stale_local_file


class Cursor:
    def __init__(self, cursor):
        self.cursor = cursor
        self.rowcount = cursor.rowcount
    async def fetchone(self):
        row = self.cursor.fetchone()
        return dict(row) if row is not None else None
    async def fetchall(self):
        return [dict(row) for row in self.cursor.fetchall()]

class Connection:
    def __init__(self, connection):
        self.connection = connection
    async def execute(self, sql, params=()):
        return Cursor(self.connection.execute(sql, params))

class StaleLocalFileCleanupTests(unittest.TestCase):
    def test_symlinked_stale_path_does_not_delete_target_file(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            target = root / "valid-queued-file.bin"
            target.write_bytes(b"keep")
            stale_link = root / "stale-link.part"
            stale_link.symlink_to(target)

            self.assertFalse(_remove_stale_local_file(str(stale_link), root))
            self.assertTrue(target.exists())
            self.assertTrue(stale_link.is_symlink())

    def test_regular_stale_file_inside_download_root_is_removed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            stale = root / "stale.part"
            stale.write_bytes(b"remove")

            self.assertTrue(_remove_stale_local_file(str(stale), root))
            self.assertFalse(stale.exists())

    def test_path_outside_download_root_is_preserved(self):
        with tempfile.TemporaryDirectory() as directory, tempfile.TemporaryDirectory() as outside:
            root = Path(directory)
            outside_file = Path(outside) / "stale.part"
            outside_file.write_bytes(b"keep")

            self.assertFalse(_remove_stale_local_file(str(outside_file), root))
            self.assertTrue(outside_file.exists())


class ScanReconciliationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.connection = sqlite3.connect(':memory:')
        self.connection.row_factory = sqlite3.Row
        self.connection.executescript('''
            CREATE TABLE topics (chat_id INTEGER, topic_id INTEGER, topic_name TEXT, is_selected INTEGER DEFAULT 0, PRIMARY KEY(chat_id, topic_id));
            CREATE TABLE files (chat_id INTEGER, topic_id INTEGER, message_id INTEGER, filename TEXT, file_type TEXT, size INTEGER, state INTEGER, attempts INTEGER DEFAULT 0, last_error TEXT, file_id TEXT, dc_id INTEGER, timestamp REAL, md5 TEXT, remote_filename TEXT, PRIMARY KEY(chat_id, message_id));
            CREATE TABLE queue_items (key TEXT PRIMARY KEY, chat_id INTEGER, topic_id INTEGER, remote_dir TEXT, filename TEXT, file_type TEXT, file_size INTEGER, file_info TEXT, metadata TEXT, local_path TEXT, compressed_path TEXT, status TEXT, attempts INTEGER, last_error TEXT, last_attempt_time REAL, updated_at REAL);
            CREATE TABLE queue_retry (key TEXT PRIMARY KEY, retry_at REAL);
            CREATE TABLE queue_processing (key TEXT PRIMARY KEY, worker_id TEXT);
            CREATE TABLE active_progress (key TEXT PRIMARY KEY);
            CREATE TABLE chat_stats (chat_id INTEGER PRIMARY KEY, total INTEGER DEFAULT 0, total_bytes INTEGER DEFAULT 0, updated_at REAL);
        ''')
        self.db = object.__new__(DatabaseManager)
        async def transaction(operation):
            result = await operation(Connection(self.connection))
            self.connection.commit()
            return result
        self.db._with_transaction = transaction

    async def asyncTearDown(self):
        self.connection.close()

    async def test_unchanged_metadata_preserves_uploaded_state_and_local_md5(self):
        self.connection.execute(
            'INSERT INTO files (chat_id, topic_id, message_id, filename, file_type, size, state, file_id, dc_id, timestamp, md5, remote_filename) VALUES (1, 0, 7, ?, ?, 100, ?, ?, 1, 123.0, ?, ?)',
            ('a.jpg', 'photo', STATE_UPLOADED, 'file-id', 'a' * 32, 'a.jpg')
        )
        await self.db.add_files(1, 0, [{'message_id': 7, 'filename': 'a.jpg', 'type': 'photo', 'size': 100, 'file_id': 'file-id', 'dc_id': 1, 'timestamp': 123.0}])
        row = self.connection.execute('SELECT state, md5, remote_filename FROM files WHERE chat_id=1 AND message_id=7').fetchone()
        self.assertEqual(row['state'], STATE_UPLOADED)
        self.assertEqual(row['md5'], 'a' * 32)
        self.assertEqual(row['remote_filename'], 'a.jpg')

    async def test_changed_attachment_resets_state_and_invalidates_queued_cache(self):
        self.connection.execute(
            'INSERT INTO files (chat_id, topic_id, message_id, filename, file_type, size, state, file_id, dc_id, timestamp, md5, remote_filename) VALUES (1, 0, 7, ?, ?, 100, ?, ?, 1, 123.0, ?, ?)',
            ('a.jpg', 'photo', STATE_UPLOADED, 'old-file-id', 'a' * 32, 'a.jpg')
        )
        self.connection.execute(
            "INSERT INTO queue_items (key, chat_id, topic_id, remote_dir, filename, file_type, file_size, file_info, metadata, local_path, compressed_path, status, attempts) VALUES (?, 1, 0, ?, ?, 'photo', 100, ?, ?, ?, ?, ?, 2)",
            ('1:7', '/backup/chat/old-topic', 'a.jpg', '{}', '{"topic_id": 0}', '/downloads/old.jpg', '/downloads/old_compressed.jpg', 'failed')
        )
        self.connection.execute('INSERT INTO queue_retry VALUES (?, ?)', ('1:7', 9999999999))
        paths = await self.db.add_files(1, 0, [{'message_id': 7, 'filename': 'a.jpg', 'type': 'photo', 'size': 140, 'file_id': 'new-file-id', 'dc_id': 1, 'timestamp': 123.0}], remote_dir='/backup/chat/new-topic')
        row = self.connection.execute('SELECT state, md5, remote_filename FROM files WHERE chat_id=1 AND message_id=7').fetchone()
        queued = self.connection.execute('SELECT status, attempts, local_path, compressed_path, remote_dir FROM queue_items WHERE key=?', ('1:7',)).fetchone()
        self.assertEqual(row['state'], STATE_UNLOADED)
        self.assertIsNone(row['md5'])
        self.assertIsNone(row['remote_filename'])
        self.assertEqual(queued['status'], STATUS_PENDING_CHECK)
        self.assertEqual(queued['attempts'], 0)
        self.assertEqual(queued['local_path'], '')
        self.assertEqual(queued['compressed_path'], '')
        self.assertEqual(queued['remote_dir'], '/backup/chat/new-topic')
        self.assertEqual(set(paths), {'/downloads/old.jpg', '/downloads/old_compressed.jpg'})
        self.assertIsNone(self.connection.execute('SELECT key FROM queue_retry WHERE key=?', ('1:7',)).fetchone())


if __name__ == '__main__':
    unittest.main()