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

    def test_application_operations_use_worker_database_manager(self):
        import tempfile
        from pathlib import Path

        async def clear_queue(self):
            return 4

        FakeDatabaseManager.clear_queue = clear_queue
        with (
            tempfile.TemporaryDirectory() as directory,
            patch.object(db_bridge, "DatabaseManager", FakeDatabaseManager),
            patch("process_control.is_instance_locked", return_value=False),
            patch("process_control.get_owned_main_pid", return_value=None),
            patch.dict("os.environ", {"TG2YA_LOCK_FILE": str(Path(directory) / "backup.lock")}),
        ):
            result = db_bridge.call_application("clear_queue")

        self.assertTrue(result.ok)
        self.assertEqual(result.value, 4)

    def test_unknown_method_fails_without_falling_back_to_sql(self):
        with patch.object(db_bridge, "DatabaseManager", FakeDatabaseManager):
            with self.assertRaises(AttributeError):
                db_bridge.call_db("not_a_database_method")


if __name__ == "__main__":
    unittest.main()
