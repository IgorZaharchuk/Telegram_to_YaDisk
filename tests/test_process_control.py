import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import process_control


class ProcessControlTests(unittest.TestCase):
    def test_instance_lock_is_exclusive_until_released(self):
        with tempfile.TemporaryDirectory() as directory:
            lock = Path(directory) / "backup.lock"
            first = process_control.acquire_instance_lock(lock)
            self.assertIsNotNone(first)
            self.assertTrue(process_control.is_instance_locked(lock))
            self.assertIsNone(process_control.acquire_instance_lock(lock))
            process_control.release_instance_lock(first)
            self.assertFalse(process_control.is_instance_locked(lock))

    def test_legacy_script_process_is_matched_by_exact_path(self):
        with tempfile.TemporaryDirectory() as directory:
            script = Path(directory) / 'telegram_bot.py'
            script.write_text('')
            process = mock.Mock()
            process.info = {
                'pid': 12345, 'cmdline': ['python3', 'telegram_bot.py'],
                'cwd': directory, 'status': process_control.psutil.STATUS_RUNNING
            }
            with mock.patch.object(process_control.psutil, 'process_iter', return_value=[process]):
                self.assertEqual(process_control.find_owned_script_process(script), 12345)
                self.assertIsNone(process_control.find_owned_script_process(script, exclude_pid=12345))
    def test_pid_file_is_atomic_json_with_owner_metadata(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "backup.pid"
            process_control.write_pid_file(path, os.getpid(), __file__)
            record = process_control._read_record(path)
            self.assertEqual(record["pid"], os.getpid())
            self.assertEqual(Path(record["script"]), Path(__file__).resolve())
            self.assertGreater(record["start_time"], 0)
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            self.assertTrue(process_control.remove_pid_file(path, os.getpid()))
            self.assertFalse(path.exists())

    def test_pid_file_cannot_be_removed_by_another_pid(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "backup.pid"
            process_control.write_pid_file(path, os.getpid(), __file__)
            self.assertFalse(process_control.remove_pid_file(path, os.getpid() + 1))
            self.assertTrue(path.exists())


if __name__ == "__main__":
    unittest.main()
