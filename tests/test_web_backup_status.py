import unittest
from unittest.mock import patch

from web import server


class DatabaseBackupStatusRecoveryTests(unittest.TestCase):
    def test_running_status_is_marked_interrupted_while_recovery_holds_job_lock(self):
        running = {"status": "running", "stage": "uploading"}
        lock_fd = 123

        def get_status(*args, **kwargs):
            self.assertTrue(acquire.called)
            return running

        def save_status(status):
            self.assertFalse(release.called)
            self.assertEqual(status["status"], "interrupted")

        with (
            patch.object(server, "acquire_instance_lock", return_value=lock_fd) as acquire,
            patch.object(server, "release_instance_lock") as release,
            patch.object(server, "call_db", side_effect=get_status),
            patch.object(server, "_save_db_backup_status", side_effect=save_status) as save,
        ):
            status = server._get_db_backup_status()

        self.assertEqual(status["status"], "interrupted")
        self.assertEqual(status["stage"], "interrupted")
        save.assert_called_once_with(status)
        release.assert_called_once_with(lock_fd)
        acquire.assert_called_once_with(server.DB_BACKUP_LOCK_FILE)

    def test_active_backup_lock_prevents_interrupted_transition(self):
        running = {"status": "running", "stage": "uploading"}

        with (
            patch.object(server, "acquire_instance_lock", return_value=None),
            patch.object(server, "call_db", return_value=running),
            patch.object(server, "_save_db_backup_status") as save,
            patch.object(server, "release_instance_lock") as release,
        ):
            status = server._get_db_backup_status()

        self.assertIs(status, running)
        save.assert_not_called()
        release.assert_not_called()

    def test_terminal_status_is_preserved_and_recovery_lock_released(self):
        completed = {"status": "completed", "stage": "completed"}
        lock_fd = 456

        with (
            patch.object(server, "acquire_instance_lock", return_value=lock_fd),
            patch.object(server, "call_db", return_value=completed),
            patch.object(server, "_save_db_backup_status") as save,
            patch.object(server, "release_instance_lock") as release,
        ):
            status = server._get_db_backup_status()

        self.assertIs(status, completed)
        save.assert_not_called()
        release.assert_called_once_with(lock_fd)

    def test_recovery_lock_is_released_when_status_read_fails(self):
        lock_fd = 789

        with (
            patch.object(server, "acquire_instance_lock", return_value=lock_fd),
            patch.object(server, "release_instance_lock") as release,
            patch.object(server, "call_db", side_effect=RuntimeError("database unavailable")),
        ):
            with self.assertRaisesRegex(RuntimeError, "database unavailable"):
                server._get_db_backup_status()

        release.assert_called_once_with(lock_fd)


if __name__ == "__main__":
    unittest.main()

    def test_recovery_lock_is_released_when_status_read_fails(self):
        lock_fd = 789

        with (
            patch.object(server, "acquire_instance_lock", return_value=lock_fd),
            patch.object(server, "release_instance_lock") as release,
            patch.object(server, "call_db", side_effect=RuntimeError("database unavailable")),
        ):
            with self.assertRaisesRegex(RuntimeError, "database unavailable"):
                server._get_db_backup_status()

        release.assert_called_once_with(lock_fd)
