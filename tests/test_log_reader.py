import tempfile
import unittest
from pathlib import Path

from log_reader import read_log_page


class LogReaderTests(unittest.TestCase):
    def test_reads_newest_page_first_and_preserves_older_pages(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "backup.log"
            path.write_text(
                "".join(f"line-{number}\\n" for number in range(53)),
                encoding="utf-8",
            )

            newest, total_pages = read_log_page(path, 1, 25)
            middle, middle_pages = read_log_page(path, 2, 25)
            oldest, oldest_pages = read_log_page(path, 3, 25)

        self.assertEqual((total_pages, middle_pages, oldest_pages), (3, 3, 3))
        self.assertEqual(newest, ["line-50\\n", "line-51\\n", "line-52\\n"])
        self.assertEqual(middle[0], "line-25\\n")
        self.assertEqual(middle[-1], "line-49\\n")
        self.assertEqual(oldest[0], "line-0\\n")
        self.assertEqual(oldest[-1], "line-24\\n")

    def test_clamps_page_to_existing_range(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "backup.log"
            path.write_text("a\\nb\\nc\\n", encoding="utf-8")
            self.assertEqual(read_log_page(path, 99, 2), (["a\\n"], 2))
            self.assertEqual(read_log_page(path, 0, 2), (["c\\n"], 2))

    def test_empty_file_has_no_pages(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "backup.log"
            path.write_text("", encoding="utf-8")
            self.assertEqual(read_log_page(path), ([], 0))

    def test_non_positive_page_size_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "backup.log"
            path.write_text("entry\\n", encoding="utf-8")
            with self.assertRaises(ValueError):
                read_log_page(path, lines_per_page=0)


if __name__ == "__main__":
    unittest.main()
