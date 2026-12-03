import json
import sqlite3
import time
import unittest

from database import DatabaseManager, STATE_SKIPPED, STATE_UPLOADED


class Cursor:
    def __init__(self, cursor):
        self.cursor = cursor
    async def fetchone(self):
        row = self.cursor.fetchone()
        return dict(row) if row is not None else None

class Connection:
    def __init__(self, connection):
        self.connection = connection
    async def execute(self, sql, params=()):
        return Cursor(self.connection.execute(sql, params))

class AtomicCompletionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.connection = sqlite3.connect(':memory:')
        self.connection.row_factory = sqlite3.Row
        self.connection.executescript('''
            CREATE TABLE queue_processing (key TEXT PRIMARY KEY, worker_id TEXT);
            CREATE TABLE queue_items (key TEXT PRIMARY KEY);
            CREATE TABLE queue_retry (key TEXT PRIMARY KEY);
            CREATE TABLE active_progress (key TEXT PRIMARY KEY);
            CREATE TABLE files (chat_id INTEGER, message_id INTEGER, state INTEGER, remote_filename TEXT, remote_dir TEXT, force_overwrite INTEGER DEFAULT 0, attempts INTEGER, last_error TEXT);
            CREATE TABLE history (timestamp REAL, chat_id INTEGER, topic_id INTEGER, message_id INTEGER, filename TEXT, status TEXT, size INTEGER, compressed_size INTEGER, stage TEXT, error TEXT, details TEXT, chat_name TEXT, topic_name TEXT);
            CREATE TABLE chat_stats (chat_id INTEGER PRIMARY KEY, uploaded INTEGER DEFAULT 0, uploaded_bytes INTEGER DEFAULT 0, skipped INTEGER DEFAULT 0, total_bytes INTEGER DEFAULT 0, updated_at REAL);
            CREATE TABLE stage_stats (stage TEXT PRIMARY KEY, processed INTEGER DEFAULT 0, success INTEGER DEFAULT 0, skipped INTEGER DEFAULT 0, updated_at REAL);
        ''')
        self.db = object.__new__(DatabaseManager)
        async def transaction(operation):
            try:
                result = await operation(Connection(self.connection))
                self.connection.commit()
                return result
            except BaseException:
                self.connection.rollback()
                raise
        self.db._with_transaction = transaction
        self.connection.execute("INSERT INTO queue_processing VALUES ('1:2', 'worker-a')")
        self.connection.execute("INSERT INTO queue_items VALUES ('1:2')")
        self.connection.execute("INSERT INTO queue_retry VALUES ('1:2')")
        self.connection.execute("INSERT INTO active_progress VALUES ('1:2')")
        self.connection.execute(
            "INSERT INTO files (chat_id, message_id, state, remote_filename, force_overwrite, attempts, last_error) "
            "VALUES (1, 2, 1, NULL, 0, 0, NULL)"
        )

    async def asyncTearDown(self):
        self.connection.close()

    def event(self):
        return {'chat_id': 1, 'topic_id': 0, 'message_id': 2, 'filename': 'file.bin',
                'size': 100, 'compressed_size': 80, 'chat_name': 'chat', 'topic_name': 'general',
                'details': {'reason': 'verified'}, 'remote_dir': '/backup/chat/general'}

    async def test_uploaded_result_and_queue_removal_are_one_transaction(self):
        committed = await self.db.complete_queue_event('1:2', 'worker-a', STATE_UPLOADED, 'file__hash.bin', self.event(), 'uploaded')
        self.assertTrue(committed)
        file_row = self.connection.execute('SELECT state, remote_filename, remote_dir FROM files').fetchone()
        self.assertEqual(file_row['state'], STATE_UPLOADED)
        self.assertEqual(file_row['remote_filename'], 'file__hash.bin')
        self.assertEqual(file_row['remote_dir'], '/backup/chat/general')
        stats = self.connection.execute('SELECT uploaded, uploaded_bytes FROM chat_stats').fetchone()
        self.assertEqual(tuple(stats), (1, 80))
        stage = self.connection.execute("SELECT processed, success FROM stage_stats WHERE stage='upload'").fetchone()
        self.assertEqual(tuple(stage), (1, 1))
        history = self.connection.execute('SELECT status, details FROM history').fetchone()
        self.assertEqual(history['status'], 'uploaded')
        self.assertEqual(json.loads(history['details']), {'reason': 'verified'})
        for table in ('queue_processing', 'queue_items', 'queue_retry', 'active_progress'):
            self.assertIsNone(self.connection.execute('SELECT key FROM ' + table + " WHERE key='1:2'").fetchone())

    async def test_lost_worker_ownership_does_not_commit_any_result(self):
        committed = await self.db.complete_queue_event('1:2', 'worker-b', STATE_UPLOADED, 'file.bin', self.event(), 'uploaded')
        self.assertFalse(committed)
        self.assertEqual(self.connection.execute('SELECT state FROM files').fetchone()[0], 1)
        self.assertEqual(self.connection.execute('SELECT COUNT(*) FROM history').fetchone()[0], 0)
        self.assertEqual(self.connection.execute('SELECT COUNT(*) FROM queue_items').fetchone()[0], 1)

    async def test_deselected_file_does_not_commit_stale_skipped_result(self):
        self.connection.execute("UPDATE files SET state = 5 WHERE chat_id = 1 AND message_id = 2")
        committed = await self.db.complete_queue_event(
            '1:2', 'worker-a', STATE_SKIPPED, 'file.bin', self.event(), 'skipped'
        )
        self.assertFalse(committed)
        self.assertEqual(self.connection.execute('SELECT state FROM files').fetchone()[0], 5)
        self.assertEqual(self.connection.execute('SELECT COUNT(*) FROM history').fetchone()[0], 0)
        self.assertEqual(self.connection.execute('SELECT COUNT(*) FROM chat_stats').fetchone()[0], 0)
        for table in ('queue_processing', 'queue_items', 'queue_retry', 'active_progress'):
            self.assertIsNone(self.connection.execute('SELECT key FROM ' + table + " WHERE key='1:2'").fetchone())

    async def test_skipped_result_updates_skipped_counters_atomically(self):
        committed = await self.db.complete_queue_event('1:2', 'worker-a', STATE_SKIPPED, 'file.bin', self.event(), 'skipped')
        self.assertTrue(committed)
        stats = self.connection.execute('SELECT skipped, total_bytes FROM chat_stats').fetchone()
        self.assertEqual(tuple(stats), (1, 100))
        stage = self.connection.execute("SELECT processed, skipped FROM stage_stats WHERE stage='check'").fetchone()
        self.assertEqual(tuple(stage), (1, 1))


if __name__ == '__main__':
    unittest.main()