import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import helpers as process_control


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

    def test_main_running_checks_lock_and_validated_pid(self):
        with (
            mock.patch.object(process_control, "is_instance_locked", return_value=True),
            mock.patch.object(process_control, "get_owned_main_pid", return_value=None),
        ):
            self.assertTrue(process_control.is_main_running("backup.pid", "backup.lock", "main.py"))

        with (
            mock.patch.object(process_control, "is_instance_locked", return_value=False),
            mock.patch.object(process_control, "get_owned_main_pid", return_value=12345),
        ):
            self.assertTrue(process_control.is_main_running("backup.pid", "backup.lock", "main.py"))

        with (
            mock.patch.object(process_control, "is_instance_locked", return_value=False),
            mock.patch.object(process_control, "get_owned_main_pid", return_value=None),
        ):
            self.assertFalse(process_control.is_main_running("backup.pid", "backup.lock", "main.py"))

    def test_process_scan_skips_symlink_resolution_errors(self):
        with tempfile.TemporaryDirectory() as directory:
            script = Path(directory) / "main.py"
            script.write_text("")
            loop = Path(directory) / "loop" / "main.py"
            loop.parent.mkdir()
            loop.symlink_to(loop)
            process = mock.Mock()
            process.info = {
                "pid": 12345,
                "cmdline": ["python3", str(loop)],
                "cwd": directory,
                "status": process_control.psutil.STATUS_RUNNING,
            }
            original_resolve = Path.resolve

            def resolve(path, *args, **kwargs):
                if path == loop:
                    raise RuntimeError("symlink loop")
                return original_resolve(path, *args, **kwargs)

            with (
                mock.patch.object(
                    process_control.psutil, "process_iter", return_value=[process]
                ),
                mock.patch.object(Path, "resolve", resolve),
            ):
                self.assertIsNone(
                    process_control.find_owned_script_process(script)
                )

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
    def test_legacy_numeric_pid_file_is_read_as_legacy_record(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "backup.pid"
            path.write_text("12345", encoding="utf-8")

            self.assertEqual(
                process_control._read_record(path),
                {"pid": 12345, "script": None, "start_time": None},
            )

    def test_invalid_legacy_pid_file_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "backup.pid"
            path.write_text("1", encoding="utf-8")

            self.assertIsNone(process_control._read_record(path))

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

    def test_signal_escalation_rejects_a_replacement_process_identity(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "backup.pid"
            process_control.write_pid_file(path, os.getpid(), __file__)
            process = mock.Mock()
            process.create_time.return_value = 123.0
            with (
                mock.patch.object(process_control, "_matches_main", return_value=True),
                mock.patch.object(process_control.psutil, "Process", return_value=process),
            ):
                identity = process_control.get_owned_main_identity(path, __file__)
                self.assertEqual(identity, (os.getpid(), 123.0))
                self.assertFalse(process_control.signal_owned_main(
                    path, __file__, 15,
                    expected_identity=(os.getpid() + 1, identity[1])
                ))
                self.assertFalse(process_control.signal_owned_main(
                    path, __file__, 15,
                    expected_identity=(os.getpid(), identity[1] + 10)
                ))

    def test_pid_file_cannot_be_removed_by_another_pid(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "backup.pid"
            process_control.write_pid_file(path, os.getpid(), __file__)
            self.assertFalse(process_control.remove_pid_file(path, os.getpid() + 1))
            self.assertTrue(path.exists())


if __name__ == "__main__":
    unittest.main()
