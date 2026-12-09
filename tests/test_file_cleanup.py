import tempfile
import time
import unittest
from pathlib import Path

from file_cleanup import cleanup_temp_files


class CleanupTests(unittest.TestCase):
    def test_preserves_queue_files_and_recent_partials(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            queued = root / "queued.compressed.mp4"
            queued.write_bytes(b"queued")
            old = root / "orphan.compressed.mp4"
            old.write_bytes(b"old")
            partial = root / "recent.tmp"
            partial.write_bytes(b"partial")
            recent_part = root / "recent.part"
            recent_part.write_bytes(b"partial")
            old_part = root / "orphan.part"
            old_part.write_bytes(b"partial")
            old_time = time.time() - 7200
            import os
            os.utime(old, (old_time, old_time))
            os.utime(old_part, (old_time, old_time))
            deleted = cleanup_temp_files(root, {str(queued)})
            self.assertEqual(deleted, 2)
            self.assertTrue(queued.exists())
            self.assertTrue(partial.exists())
            self.assertTrue(recent_part.exists())
            self.assertFalse(old.exists())
            self.assertFalse(old_part.exists())

    def test_removes_only_empty_nested_directories_and_preserves_root(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "download"
            empty_nested = root / "empty" / "nested"
            empty_nested.mkdir(parents=True)
            nonempty = root / "keep"
            nonempty.mkdir()
            (nonempty / "user-file.txt").write_text("keep")
            self.assertEqual(cleanup_temp_files(root, set()), 0)
            self.assertTrue(root.is_dir())
            self.assertFalse((root / "empty").exists())
            self.assertTrue(nonempty.is_dir())
            self.assertTrue((nonempty / "user-file.txt").exists())

    def test_does_not_follow_symlink_directories(self):
        with tempfile.TemporaryDirectory() as directory, tempfile.TemporaryDirectory() as outside:
            root = Path(directory)
            outside_file = Path(outside) / "outside.compressed.mp4"
            outside_file.write_bytes(b"keep")
            (root / "linked").symlink_to(outside, target_is_directory=True)
            self.assertEqual(cleanup_temp_files(root, set()), 0)
            self.assertTrue(outside_file.exists())

    def test_rejects_project_directory_and_its_parents(self):
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory) / "project"
            base.mkdir()
            protected = base / "important.compressed.mp4"
            protected.write_bytes(b"keep")
            with self.assertRaises(ValueError):
                cleanup_temp_files(base, set(), base_dir=base)
            with self.assertRaises(ValueError):
                cleanup_temp_files(base.parent, set(), base_dir=base)
            with self.assertRaises(ValueError):
                cleanup_temp_files("../outside", set(), base_dir=base)
            self.assertTrue(protected.exists())


if __name__ == "__main__":
    unittest.main()
