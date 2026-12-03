import os
import tempfile
import unittest
from pathlib import Path

from util.env_file import update_env_value


class EnvFileUpdateTests(unittest.TestCase):
    def test_value_is_written_literally_and_other_entries_are_preserved(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / ".env"
            path.write_text("BOT_TOKEN=keep\nSTRING_SESSION=old\nOTHER=value\n")
            os.chmod(path, 0o600)

            update_env_value(
                str(path), "STRING_SESSION",
                "abc'\"; __import__('os').system('false')",
            )

            self.assertEqual(
                path.read_text(),
                "BOT_TOKEN=keep\nSTRING_SESSION=abc'\"; __import__('os').system('false')\nOTHER=value\n",
            )
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)

    def test_permissive_existing_file_is_restricted_when_secret_is_written(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / ".env"
            path.write_text("BOT_TOKEN=keep\nSTRING_SESSION=old\n")
            os.chmod(path, 0o644)

            update_env_value(str(path), "STRING_SESSION", "new-secret")

            self.assertEqual(path.read_text(), "BOT_TOKEN=keep\nSTRING_SESSION=new-secret\n")
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)

    def test_duplicate_keys_are_collapsed(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / ".env"
            path.write_text("A=1\nSTRING_SESSION=old\nSTRING_SESSION=duplicate\n")
            update_env_value(str(path), "STRING_SESSION", "new")
            self.assertEqual(path.read_text(), "A=1\nSTRING_SESSION=new\n")

    def test_multiline_value_is_rejected_without_changing_file(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / ".env"
            path.write_text("STRING_SESSION=old\n")
            with self.assertRaises(ValueError):
                update_env_value(
                    str(path), "STRING_SESSION",
                    "first\nBOT_TOKEN=overwritten",
                )
            self.assertEqual(path.read_text(), "STRING_SESSION=old\n")


if __name__ == "__main__":
    unittest.main()
