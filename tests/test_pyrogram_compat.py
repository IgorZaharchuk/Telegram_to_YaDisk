"""Regression tests for the Pyrogram/Python 3.14 import bootstrap."""

import subprocess
import sys
import unittest


class PyrogramCompatibilityTests(unittest.TestCase):
    def test_application_import_bootstraps_pyrogram_in_fresh_process(self):
        code = (
            "import asyncio; "
            "import telegram_client; "
            "import pyrogram; "
            "assert asyncio.get_event_loop() is not None; "
            "print('PYROGRAM_IMPORT_OK')"
        )
        result = subprocess.run(
            [sys.executable, "-c", code],
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("PYROGRAM_IMPORT_OK", result.stdout)


if __name__ == "__main__":
    unittest.main()
