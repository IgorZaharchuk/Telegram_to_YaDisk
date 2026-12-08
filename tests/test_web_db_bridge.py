import unittest
from unittest.mock import patch

import web.db_bridge as db_bridge


class FakeDatabaseManager:
    instances = 0

    def __init__(self):
        type(self).instances += 1

    async def echo(self, value):
        return value

    async def close(self):
        return None


class DatabaseBridgeTests(unittest.TestCase):
    def setUp(self):
        db_bridge.shutdown()
        db_bridge._manager = None

    def tearDown(self):
        db_bridge.shutdown()
        FakeDatabaseManager.instances = 0

    def test_calls_reuse_one_loop_and_manager(self):
        with patch.object(db_bridge, "DatabaseManager", FakeDatabaseManager):
            self.assertEqual(db_bridge.call_db("echo", "first"), "first")
            loop = db_bridge._loop
            self.assertEqual(db_bridge.call_db("echo", "second"), "second")

        self.assertIs(db_bridge._loop, loop)
        self.assertEqual(FakeDatabaseManager.instances, 1)

    def test_unknown_method_fails_without_falling_back_to_sql(self):
        with patch.object(db_bridge, "DatabaseManager", FakeDatabaseManager):
            with self.assertRaises(AttributeError):
                db_bridge.call_db("not_a_database_method")


if __name__ == "__main__":
    unittest.main()
