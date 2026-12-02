import asyncio
import unittest

import aiosqlite

from database import DatabaseManager


class SharedConnectionLockTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.db = object.__new__(DatabaseManager)
        self.db._loaded = True
        self.db._write_lock = asyncio.Lock()
        self.db._db = await aiosqlite.connect(':memory:')
        self.db._db.row_factory = aiosqlite.Row
        await self.db._db.execute('CREATE TABLE sample (value INTEGER)')
        await self.db._db.execute('INSERT INTO sample VALUES (0)')
        await self.db._db.commit()

    async def asyncTearDown(self):
        await self.db._db.close()

    async def test_read_cursor_waits_until_shared_transaction_commits(self):
        transaction_started = asyncio.Event()
        allow_commit = asyncio.Event()

        async def update(connection):
            await connection.execute('UPDATE sample SET value = 1')
            transaction_started.set()
            await allow_commit.wait()

        transaction_task = asyncio.create_task(self.db._with_transaction(update))
        await transaction_started.wait()
        read_task = asyncio.create_task(self.db.execute('SELECT value FROM sample'))
        await asyncio.sleep(0)
        self.assertFalse(read_task.done(), 'read must wait while a write transaction is open')
        allow_commit.set()
        await transaction_task
        cursor = await read_task
        row = await cursor.fetchone()
        self.assertEqual(row['value'], 1)


if __name__ == '__main__':
    unittest.main()